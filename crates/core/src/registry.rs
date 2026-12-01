//! Shared connection registry: exactly one datagram reader per peer.
//!
//! Rooms share this registry. The registry never decides which room a packet
//! belongs to; it forwards inbound datagrams to the room dispatcher.

use crate::addrs::order_candidates;
use ant_quic::high_level::Connection;
use ant_quic::{LinkConn, P2pEndpoint, P2pLinkConn, PeerId, StrategyConfig};
use bytes::Bytes;
use futures_util::StreamExt;
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, mpsc};

#[derive(Debug)]
pub struct InboundDatagram {
    pub peer: PeerId,
    pub packet: Vec<u8>,
}

pub struct ConnEntry {
    /// DatagramMux-aware connection wrapper. Always send/read application
    /// datagrams through `LinkConn`, never raw `Connection` datagrams.
    pub conn: Arc<P2pLinkConn>,
    pub last_used: Instant,
    pub persistent: bool,
    pub method: String,
    pub generation: u64,
}

#[derive(Default)]
struct RegistryState {
    conns: HashMap<PeerId, ConnEntry>,
    pending: HashMap<PeerId, VecDeque<Bytes>>,
    dialing: HashSet<PeerId>,
    keep: HashSet<PeerId>,
    suppressed: HashSet<PeerId>,
    upgrading: HashSet<PeerId>,
    addrs: HashMap<PeerId, Vec<SocketAddr>>,
    coordinators: HashMap<PeerId, SocketAddr>,
    active: HashMap<PeerId, Instant>,
}

pub struct ConnectionRegistry {
    pub endpoint: Arc<P2pEndpoint>,
    state: Mutex<RegistryState>,
    inbound_tx: mpsc::Sender<InboundDatagram>,
    max_conns: usize,
    pending_limit: usize,
    keepalive: Duration,
    next_generation: AtomicU64,
}

const DIAL_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(3);

/// A peer with recent application data is kept alive for `12 * keepalive`
/// (default 60s). If the link drops inside the window it is redialed; after
/// the window expires with no traffic, a non-pinned peer is left disconnected.

impl ConnectionRegistry {
    pub fn new(
        endpoint: Arc<P2pEndpoint>,
        max_conns: usize,
        keepalive: Duration,
    ) -> (Arc<Self>, mpsc::Receiver<InboundDatagram>) {
        let (inbound_tx, inbound_rx) = mpsc::channel(4096);
        (
            Arc::new(Self {
                endpoint,
                state: Mutex::new(RegistryState::default()),
                inbound_tx,
                max_conns,
                pending_limit: 8,
                keepalive,
                next_generation: AtomicU64::new(1),
            }),
            inbound_rx,
        )
    }

    pub async fn add_connection(
        self: &Arc<Self>,
        peer: PeerId,
        conn: Connection,
        persistent: bool,
        method: String,
    ) {
        let remote = conn.remote_address();
        let conn = Arc::new(P2pLinkConn::new(conn, peer, remote));
        let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
        let (pending, rejected, existing, installed) = {
            let mut st = self.state.lock().await;
            st.dialing.remove(&peer);
            if st.suppressed.contains(&peer) {
                (VecDeque::new(), true, None, false)
            } else {
                let keep = st.keep.contains(&peer);
                let existing_conn = st
                    .conns
                    .get(&peer)
                    .filter(|entry| entry.conn.is_open())
                    .map(|entry| Arc::clone(&entry.conn));
                if let Some(existing_conn) = existing_conn {
                    if let Some(entry) = st.conns.get_mut(&peer) {
                        entry.persistent |= persistent || keep;
                    }
                    (
                        st.pending.remove(&peer).unwrap_or_default(),
                        false,
                        Some(existing_conn),
                        false,
                    )
                } else {
                    st.conns.insert(
                        peer,
                        ConnEntry {
                            conn: Arc::clone(&conn),
                            last_used: Instant::now(),
                            persistent: persistent || keep,
                            method: method.clone(),
                            generation,
                        },
                    );
                    (
                        st.pending.remove(&peer).unwrap_or_default(),
                        false,
                        None,
                        true,
                    )
                }
            }
        };
        if rejected {
            tracing::info!(peer = %peer.to_hex(), "rejected inbound connection for manually disconnected peer");
            conn.close(0, "disconnected by user");
            return;
        }
        if let Some(existing) = existing {
            tracing::info!(peer = %peer.to_hex(), method, "duplicate peer connection ignored; keeping existing");
            conn.close(0, "duplicate connection");
            for packet in pending {
                if let Err(err) = existing.send_datagram(packet) {
                    tracing::warn!(peer = %peer.to_hex(), %err, "flush pending datagram failed");
                    break;
                }
            }
            return;
        }
        debug_assert!(installed);
        tracing::info!(peer = %peer.to_hex(), persistent, method, "peer connection installed");
        self.spawn_datagram_reader(peer, Arc::clone(&conn), generation);
        self.spawn_path_events(peer, Arc::clone(&conn), generation);

        for packet in pending {
            if let Err(err) = conn.send_datagram(packet) {
                tracing::warn!(peer = %peer.to_hex(), %err, "flush pending datagram failed");
                break;
            }
        }
    }

    fn spawn_datagram_reader(self: &Arc<Self>, peer: PeerId, conn: Arc<P2pLinkConn>, generation: u64) {
        let tx = self.inbound_tx.clone();
        let registry = Arc::clone(self);
        tokio::spawn(async move {
            // `recv_datagrams` is the DatagramMux-aware path: it prefixes and
            // strips RFC 9297 Context ID 1, so app datagrams coexist with
            // MASQUE relay sessions on the same outer connection.
            let mut stream = conn.recv_datagrams();
            while let Some(data) = stream.next().await {
                let current = registry
                    .state
                    .lock()
                    .await
                    .conns
                    .get(&peer)
                    .is_some_and(|entry| entry.generation == generation);
                if !current {
                    tracing::debug!(peer = %peer.to_hex(), generation, "stale datagram reader exited");
                    return;
                }
                tracing::debug!(peer = %peer.to_hex(), bytes = data.len(), "inbound datagram received");
                // One-byte zero frames are our link heartbeats. Any larger
                // datagram is real room traffic and refreshes the reconnect window.
                if data.len() > 1 {
                    registry
                        .state
                        .lock()
                        .await
                        .active
                        .insert(peer, Instant::now());
                }
                if tx
                    .send(InboundDatagram {
                        peer,
                        packet: data.to_vec(),
                    })
                    .await
                    .is_err()
                {
                    return;
                }
            }
            tracing::info!(peer = %peer.to_hex(), "datagram stream ended");
        });
    }

    fn spawn_path_events(self: &Arc<Self>, peer: PeerId, conn: Arc<P2pLinkConn>, generation: u64) {
        let mut migrations = conn.inner().subscribe_path_migrations();
        let mut drains = conn.inner().subscribe_virtual_route_drains();
        let registry = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    event = migrations.recv() => match event {
                        Ok(info) => {
                            tracing::info!(
                                peer = %peer.to_hex(),
                                old = %info.old_remote,
                                new = %info.new_remote,
                                via_relay = info.via_relay,
                                rolled_back = info.rolled_back,
                                "connection path migrated"
                            );
                            if !info.via_relay && !info.rolled_back {
                                let mut st = registry.state.lock().await;
                                if let Some(entry) = st.conns.get_mut(&peer)
                                    && entry.generation == generation
                                {
                                    entry.method = "Direct(migrated)".to_owned();
                                }
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                            tracing::warn!(peer = %peer.to_hex(), skipped, "path migration events lagged");
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                    },
                    addr = drains.recv() => match addr {
                        Ok(addr) => {
                            tracing::debug!(peer = %peer.to_hex(), %addr, "virtual relay route drained");
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                    },
                }
            }
        });
    }

    /// Send a packet, queueing it and dialing the peer when necessary.
    pub async fn send_or_dial(
        self: &Arc<Self>,
        peer: PeerId,
        addrs: &[SocketAddr],
        coordinator: Option<SocketAddr>,
        packet: Vec<u8>,
    ) -> bool {
        let start_dial = {
            let mut st = self.state.lock().await;
            if st.suppressed.contains(&peer) {
                return false;
            }
            st.active.insert(peer, Instant::now());
            if !addrs.is_empty() {
                st.addrs.insert(peer, addrs.to_vec());
            }
            if let Some(coordinator) = coordinator {
                st.coordinators.insert(peer, coordinator);
            }
            if st.conns.get(&peer).is_some_and(|e| !e.conn.is_open()) {
                st.conns.remove(&peer);
            }
            if let Some(entry) = st.conns.get_mut(&peer) {
                entry.last_used = Instant::now();
                match entry.conn.send_datagram(Bytes::from(packet)) {
                    Ok(()) => tracing::debug!(peer = %peer.to_hex(), "outbound datagram sent"),
                    Err(err) => {
                        tracing::warn!(peer = %peer.to_hex(), %err, "send_datagram failed");
                    }
                }
                false
            } else {
                let q = st.pending.entry(peer).or_default();
                if q.len() >= self.pending_limit {
                    q.pop_front();
                }
                q.push_back(Bytes::from(packet));
                st.dialing.insert(peer)
            }
        };
        if start_dial {
            tracing::info!(peer = %peer.to_hex(), "lazy dial on first packet");
            let me = Arc::clone(self);
            tokio::spawn(async move { me.dial_peer(peer).await });
            true
        } else {
            true
        }
    }

    pub async fn note_addrs(&self, peer: PeerId, addrs: &[SocketAddr]) {
        if addrs.is_empty() {
            return;
        }
        self.state.lock().await.addrs.insert(peer, addrs.to_vec());
    }

    /// Ensure a connection exists within a short budget. Used by the M5 data
    /// path before falling back to the tree relay.
    pub async fn ensure_connected(
        self: &Arc<Self>,
        peer: PeerId,
        addrs: &[SocketAddr],
        coordinator: Option<SocketAddr>,
        budget: Duration,
    ) -> bool {
        {
            let mut st = self.state.lock().await;
            if st.suppressed.contains(&peer) {
                return false;
            }
            st.active.insert(peer, Instant::now());
            if !addrs.is_empty() {
                st.addrs.insert(peer, addrs.to_vec());
            }
        }
        if self.is_connected(&peer).await {
            return true;
        }
        let started = {
            let mut st = self.state.lock().await;
            if !addrs.is_empty() {
                st.addrs.insert(peer, addrs.to_vec());
            }
            if let Some(coordinator) = coordinator {
                st.coordinators.insert(peer, coordinator);
            }
            if st.dialing.contains(&peer) {
                false
            } else {
                st.dialing.insert(peer);
                true
            }
        };
        if started {
            let me = Arc::clone(self);
            let _ = tokio::time::timeout(budget, me.dial_peer(peer)).await;
        }
        let deadline = tokio::time::Instant::now() + budget;
        loop {
            if self.is_connected(&peer).await {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Mark a peer as recently active without pinning it. The keepalive loop
    /// will retry the connection for the data-idle window.
    pub(crate) async fn mark_active(&self, peer: PeerId) {
        self.state.lock().await.active.insert(peer, Instant::now());
    }

    /// Start a direct connection attempt in the background. The first data
    /// packet can take the relay path while this runs.
    pub(crate) async fn start_connect(
        self: &Arc<Self>,
        peer: PeerId,
        addrs: &[SocketAddr],
        coordinator: Option<SocketAddr>,
    ) {
        let started = {
            let mut st = self.state.lock().await;
            if st.suppressed.contains(&peer) {
                false
            } else {
                if st
                    .conns
                    .get(&peer)
                    .is_some_and(|entry| !entry.conn.is_open())
                {
                    st.conns.remove(&peer);
                }
                if st.conns.contains_key(&peer) || st.dialing.contains(&peer) {
                    false
                } else {
                    if !addrs.is_empty() {
                        st.addrs.insert(peer, addrs.to_vec());
                    }
                    if let Some(coordinator) = coordinator {
                        st.coordinators.insert(peer, coordinator);
                    }
                    st.dialing.insert(peer);
                    true
                }
            }
        };
        if started {
            let me = Arc::clone(self);
            tokio::spawn(async move { me.dial_peer(peer).await });
        }
    }

    async fn attempt_direct(
        endpoint: Arc<P2pEndpoint>,
        peer: PeerId,
        addr: SocketAddr,
    ) -> (SocketAddr, Result<String, String>) {
        let (ipv4, ipv6) = if addr.is_ipv4() {
            (Some(addr), None)
        } else {
            (None, Some(addr))
        };
        let attempted = tokio::time::timeout(
            DIAL_ATTEMPT_TIMEOUT,
            endpoint.connect_with_fallback(ipv4, ipv6, None, Some(peer)),
        )
        .await;
        let outcome = match attempted {
            Ok(Ok((peer_conn, _))) => Ok(format!("{:?}", peer_conn.traversal_method)),
            Ok(Err(err)) => Err(err.to_string()),
            Err(_) => Err("timeout".to_owned()),
        };
        (addr, outcome)
    }

    #[allow(deprecated)]
    async fn dial_peer(self: Arc<Self>, peer: PeerId) {
        let candidates = {
            let st = self.state.lock().await;
            st.addrs.get(&peer).cloned().unwrap_or_default()
        };
        if candidates.is_empty() {
            self.dial_failed(peer, "no advertised addresses").await;
            return;
        }
        let coordinator = self.state.lock().await.coordinators.get(&peer).copied();
        if let Some(coordinator) = coordinator {
            let coordinated = tokio::time::timeout(
                DIAL_ATTEMPT_TIMEOUT,
                self.endpoint.connect_to_peer(peer, Some(coordinator)),
            )
            .await;
            match coordinated {
                Ok(Ok(peer_conn)) => {
                    let method = format!("{:?}", peer_conn.traversal_method);
                    let relay = is_relay_method(&method);
                    let keep = self.state.lock().await.keep.contains(&peer);
                    self.evict_for_capacity(peer, relay).await;
                    if let Ok(Some(conn)) = self.endpoint.get_quic_connection(&peer) {
                        tracing::info!(
                            peer = %peer.to_hex(),
                            %coordinator,
                            method,
                            "tree-coordinated connection succeeded"
                        );
                        self.add_connection(peer, conn, keep, method).await;
                        return;
                    }
                }
                Ok(Err(err)) => {
                    tracing::info!(
                        peer = %peer.to_hex(),
                        %coordinator,
                        %err,
                        "tree-coordinated attempt failed; falling back"
                    );
                }
                Err(_) => {
                    tracing::info!(
                        peer = %peer.to_hex(),
                        %coordinator,
                        "tree-coordinated attempt timed out; falling back"
                    );
                }
            }
        }

        let mut last_error = None;
        let ordered = order_candidates(&candidates);
        let mut attempts = tokio::task::JoinSet::new();
        for addr in ordered.iter().take(3) {
            let endpoint = Arc::clone(&self.endpoint);
            let addr = *addr;
            attempts.spawn(async move { Self::attempt_direct(endpoint, peer, addr).await });
        }
        while let Some(joined) = attempts.join_next().await {
            let (addr, outcome) = match joined {
                Ok(result) => result,
                Err(err) => {
                    last_error = Some(format!("dial task failed: {err}"));
                    continue;
                }
            };
            match outcome {
                Ok(method) => {
                    if self.state.lock().await.suppressed.contains(&peer) {
                        let _ = self.endpoint.disconnect(&peer).await;
                        self.state.lock().await.dialing.remove(&peer);
                        attempts.abort_all();
                        tracing::info!(peer = %peer.to_hex(), "dial cancelled by user disconnect");
                        return;
                    }
                    let relay = is_relay_method(&method);
                    let keep = self.state.lock().await.keep.contains(&peer);
                    self.evict_for_capacity(peer, relay).await;
                    match self.endpoint.get_quic_connection(&peer) {
                        Ok(Some(conn)) => {
                            tracing::info!(peer = %peer.to_hex(), addr = %addr, method, "parallel lazy dial succeeded");
                            attempts.abort_all();
                            self.add_connection(peer, conn, keep, method).await;
                            return;
                        }
                        Ok(None) => {
                            last_error = Some(format!("{addr}: connected but no QUIC handle"));
                        }
                        Err(err) => last_error = Some(format!("{addr}: {err}")),
                    }
                }
                Err(err) => {
                    tracing::debug!(peer = %peer.to_hex(), %addr, %err, "parallel lazy dial candidate failed");
                    last_error = Some(format!("{addr}: {err}"));
                }
            }
        }
        attempts.abort_all();
        self.dial_failed(
            peer,
            &last_error.unwrap_or_else(|| "no dialable address".to_owned()),
        )
        .await;
    }

    async fn dial_failed(&self, peer: PeerId, reason: &str) {
        tracing::warn!(peer = %peer.to_hex(), reason, "lazy dial failed");
        let mut st = self.state.lock().await;
        st.dialing.remove(&peer);
        st.pending.remove(&peer);
    }

    async fn evict_for_capacity(&self, want: PeerId, incoming_relay: bool) {
        if self.max_conns == 0 || incoming_relay {
            return;
        }
        let (victim, over_limit) = {
            let st = self.state.lock().await;
            if st.conns.contains_key(&want) {
                (None, false)
            } else {
                let count = st
                    .conns
                    .iter()
                    .filter(|(p, e)| !st.keep.contains(*p) && !is_relay_method(&e.method))
                    .count();
                if count < self.max_conns {
                    (None, false)
                } else {
                    let victim = st
                        .conns
                        .iter()
                        .filter(|(p, e)| {
                            **p != want
                                && !e.persistent
                                && !st.keep.contains(*p)
                                && !is_relay_method(&e.method)
                        })
                        .min_by_key(|(_, e)| e.last_used)
                        .map(|(p, _)| *p);
                    (victim, victim.is_none())
                }
            }
        };
        if let Some(victim) = victim {
            tracing::info!(peer = %victim.to_hex(), "max connections exceeded; closing oldest idle link");
            let _ = self.endpoint.disconnect(&victim).await;
            self.state.lock().await.conns.remove(&victim);
        } else if over_limit {
            tracing::warn!(
                max_conn = self.max_conns,
                "max non-relay connections reached; no idle non-kept link to evict"
            );
        }
    }

    pub async fn keep_peer(self: &Arc<Self>, peer: PeerId, addrs: &[SocketAddr]) {
        let connected = {
            let mut st = self.state.lock().await;
            st.suppressed.remove(&peer);
            st.keep.insert(peer);
            if !addrs.is_empty() {
                st.addrs.insert(peer, addrs.to_vec());
            }
            if let Some(entry) = st.conns.get_mut(&peer) {
                entry.persistent = true;
                entry.conn.is_open()
            } else {
                false
            }
        };
        tracing::info!(peer = %peer.to_hex(), "peer pinned for keepalive");
        if !connected {
            self.start_dial(peer).await;
        }
    }

    pub async fn unkeep_peer(&self, peer: PeerId) {
        {
            let mut st = self.state.lock().await;
            st.keep.remove(&peer);
            st.suppressed.insert(peer);
            st.conns.remove(&peer);
            st.pending.remove(&peer);
            st.dialing.remove(&peer);
            st.active.remove(&peer);
        }
        let _ = self.endpoint.disconnect(&peer).await;
        tracing::info!(peer = %peer.to_hex(), "peer unpinned and disconnected");
    }

    pub async fn keep_peers(&self) -> HashSet<PeerId> {
        self.state.lock().await.keep.clone()
    }

    async fn start_dial(self: &Arc<Self>, peer: PeerId) {
        let started = {
            let mut st = self.state.lock().await;
            if st.suppressed.contains(&peer) {
                false
            } else {
                st.dialing.insert(peer)
            }
        };
        if started {
            tracing::info!(peer = %peer.to_hex(), "dialing pinned peer");
            let me = Arc::clone(self);
            tokio::spawn(async move { me.dial_peer(peer).await });
        }
    }

    pub fn spawn_keepalive(self: &Arc<Self>) {
        let me = Arc::clone(self);
        tokio::spawn(async move {
            let interval = me.keepalive.max(Duration::from_secs(1));
            let data_idle = interval.saturating_mul(12);
            loop {
                tokio::time::sleep(interval).await;
                let now = Instant::now();
                let peers: Vec<(PeerId, bool)> = {
                    let mut st = me.state.lock().await;
                    let keep = st.keep.clone();
                    st.active.retain(|peer, seen| {
                        keep.contains(peer) || now.duration_since(*seen) <= data_idle
                    });
                    let mut peers: Vec<(PeerId, bool)> =
                        keep.iter().copied().map(|peer| (peer, true)).collect();
                    for peer in st.active.keys() {
                        if !keep.contains(peer) {
                            peers.push((*peer, false));
                        }
                    }
                    peers.retain(|(peer, persistent)| {
                        if *persistent && !st.addrs.contains_key(peer) {
                            st.keep.remove(peer);
                            tracing::info!(peer = %peer.to_hex(), "kept peer has no addresses; unpinned");
                            false
                        } else {
                            true
                        }
                    });
                    peers
                };
                for (peer, _persistent) in peers {
                    let (conn, last_used) = {
                        let st = me.state.lock().await;
                        let entry = st.conns.get(&peer).filter(|entry| entry.conn.is_open());
                        (
                            entry.map(|entry| entry.conn.clone()),
                            entry.map(|entry| entry.last_used),
                        )
                    };
                    if let Some(conn) = conn {
                        // Real traffic already keeps the NAT mapping warm.
                        if last_used.is_some_and(|seen| now.duration_since(seen) < interval) {
                            continue;
                        }
                        if let Err(err) = conn.send_datagram(Bytes::from_static(&[0])) {
                            tracing::debug!(peer = %peer.to_hex(), %err, "link heartbeat failed");
                        }
                    } else {
                        me.start_dial(peer).await;
                    }
                }
            }
        });
    }

    pub fn spawn_upgrades(self: &Arc<Self>) {
        let me = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(30)).await;
                let peers: Vec<PeerId> = {
                    let st = me.state.lock().await;
                    st.conns
                        .iter()
                        .filter(|(_, e)| {
                            e.conn.is_open()
                                && (e.method == "HolePunch" || is_relay_method(&e.method))
                        })
                        .map(|(peer, _)| *peer)
                        .collect()
                };
                for peer in peers {
                    me.try_direct_upgrade(peer).await;
                }
            }
        });
    }

    async fn try_direct_upgrade(self: &Arc<Self>, peer: PeerId) {
        let old = {
            let mut st = self.state.lock().await;
            if st.suppressed.contains(&peer) || st.upgrading.contains(&peer) {
                return;
            }
            let old = match st.conns.get(&peer) {
                Some(entry)
                    if entry.conn.is_open()
                        && (entry.method == "HolePunch" || is_relay_method(&entry.method)) =>
                {
                    entry.conn.clone()
                }
                _ => return,
            };
            st.upgrading.insert(peer);
            old
        };

        let addrs = {
            let st = self.state.lock().await;
            st.addrs.get(&peer).cloned().unwrap_or_default()
        };
        let mut upgraded = false;
        for addr in order_candidates(&addrs) {
            let (ipv4, ipv6) = if addr.is_ipv4() {
                (Some(addr), None)
            } else {
                (None, Some(addr))
            };
            let mut strategy = StrategyConfig::default();
            strategy.relay_enabled = false;
            strategy.max_holepunch_rounds = 1;
            strategy.ipv4_timeout = Duration::from_secs(10);
            strategy.ipv6_timeout = Duration::from_secs(10);
            strategy.holepunch_timeout = Duration::from_secs(10);
            let result = self
                .endpoint
                .connect_with_fallback(ipv4, ipv6, Some(strategy), Some(peer))
                .await;
            let Ok((peer_conn, _)) = result else {
                continue;
            };
            let method = format!("{:?}", peer_conn.traversal_method);
            if method != "Direct" {
                continue;
            }
            if let Ok(Some(conn)) = self.endpoint.get_quic_connection(&peer) {
                let keep = self.state.lock().await.keep.contains(&peer);
                self.add_connection(peer, conn, keep, method).await;
                old.close(0, "upgrade to direct");
                tracing::info!(peer = %peer.to_hex(), addr = %addr, "upgraded to Direct");
                upgraded = true;
                break;
            }
        }
        let _ = upgraded;
        self.state.lock().await.upgrading.remove(&peer);
    }

    pub async fn conn_methods(&self) -> HashMap<PeerId, String> {
        self.state
            .lock()
            .await
            .conns
            .iter()
            .filter(|(_, e)| e.conn.is_open())
            .map(|(p, e)| (*p, e.method.clone()))
            .collect()
    }

    pub async fn is_connected(&self, peer: &PeerId) -> bool {
        self.state
            .lock()
            .await
            .conns
            .get(peer)
            .is_some_and(|e| e.conn.is_open())
    }
}

fn is_relay_method(method: &str) -> bool {
    method.to_ascii_lowercase().contains("relay")
}
