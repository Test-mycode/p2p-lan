//! Shared connection registry: exactly one datagram reader per peer.
//!
//! Rooms share this registry. The registry never decides which room a packet
//! belongs to; it forwards inbound datagrams to the room dispatcher.

use crate::addrs::order_candidates;
use crate::relay_pool::RelayPool;
use ant_quic::high_level::Connection;
use ant_quic::{LinkConn, P2pEndpoint, P2pLinkConn, PeerId, StrategyConfig};
use bytes::Bytes;
use futures_util::StreamExt;
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, mpsc};

#[derive(Debug)]
pub struct InboundDatagram {
    pub peer: PeerId,
    pub packet: Bytes,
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
    /// Underlay address of a peer as seen through a live connection. This is
    /// path-scoped and never published in the room roster.
    peer_remote: HashMap<PeerId, SocketAddr>,
    /// Local reflexive addresses observed by each peer. Kept only for local
    /// diagnostics; it is not a dial hint for other peers.
    peer_observed: HashMap<PeerId, Vec<SocketAddr>>,
    coordinators: HashMap<PeerId, SocketAddr>,
    relays: HashMap<PeerId, Vec<SocketAddr>>,
    probe_addrs: HashSet<SocketAddr>,
    active: HashMap<PeerId, Instant>,
}

pub struct ConnectionRegistry {
    pub endpoint: Arc<P2pEndpoint>,
    state: Mutex<RegistryState>,
    inbound_tx: mpsc::Sender<InboundDatagram>,
    max_conns: usize,
    relay_pool: RelayPool,
    pending_limit: usize,
    keepalive: Duration,
    next_generation: AtomicU64,
}

const CONNECT_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(30);

/// A peer with recent application data is kept alive for `12 * keepalive`
/// (default 60s). If the link drops inside the window it is redialed; after
/// the window expires with no traffic, a non-pinned peer is left disconnected.

impl ConnectionRegistry {
    pub fn new(
        endpoint: Arc<P2pEndpoint>,
        max_conns: usize,
        keepalive: Duration,
        relay_addrs: Vec<SocketAddr>,
    ) -> (Arc<Self>, mpsc::Receiver<InboundDatagram>) {
        let (inbound_tx, inbound_rx) = mpsc::channel(4096);
        (
            Arc::new(Self {
                endpoint,
                state: Mutex::new(RegistryState::default()),
                inbound_tx,
                max_conns,
                relay_pool: RelayPool::new(relay_addrs),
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
        let observed = conn.all_observed_addresses();
        let conn = Arc::new(P2pLinkConn::new(conn, peer, remote));
        let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
        let (pending, rejected, existing, installed) = {
            let mut st = self.state.lock().await;
            st.peer_remote.insert(peer, remote);
            st.peer_observed.insert(peer, observed);
            if let Some(observed) = st.peer_observed.get(&peer) {
                tracing::debug!(
                    peer = %peer.to_hex(),
                    remote = %remote,
                    observed = ?observed,
                    "per-peer underlay addresses"
                );
            }
            st.dialing.remove(&peer);
            if st.suppressed.contains(&peer) {
                (VecDeque::new(), true, None, false)
            } else {
                let keep = st.keep.contains(&peer);
                // Only a verified direct upgrade may replace a live path.
                // An inbound/lazy connection racing with the upgrade must not
                // steal the existing link.
                let replacing = st.upgrading.contains(&peer) && is_direct_method(&method);
                let existing_conn = st
                    .conns
                    .get(&peer)
                    .filter(|entry| entry.conn.is_open())
                    .map(|entry| Arc::clone(&entry.conn));
                if let Some(existing_conn) = existing_conn.filter(|_| !replacing) {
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
                    // A direct upgrade holds `upgrading` and intentionally
                    // replaces the old relay/hole-punch entry. The caller
                    // closes the old connection after the new reader is
                    // installed. Normal duplicate dials still keep the
                    // existing connection.
                    st.conns.remove(&peer);
                    // A replacement link has a new path; do not reuse the old
                    // link's RTT until the first probe on this connection.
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
        // Populate the relay cost immediately instead of waiting for the
        // periodic probe tick.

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
            let closed = conn.inner().closed();
            tokio::pin!(closed);
            loop {
                let data = tokio::select! {
                    _ = &mut closed => {
                        tracing::debug!(peer = %peer.to_hex(), generation, "connection closed; datagram reader exited");
                        return;
                    }
                    data = stream.next() => match data {
                        Some(data) => data,
                        None => {
                            tracing::info!(peer = %peer.to_hex(), "datagram stream ended");
                            return;
                        }
                    },
                };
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
                        packet: data,
                    })
                    .await
                    .is_err()
                {
                    return;
                }
            }
        });
    }

    fn spawn_path_events(self: &Arc<Self>, peer: PeerId, conn: Arc<P2pLinkConn>, generation: u64) {
        let mut migrations = conn.inner().subscribe_path_migrations();
        let mut drains = conn.inner().subscribe_virtual_route_drains();
        let registry = Arc::clone(self);
        tokio::spawn(async move {
            let closed = conn.inner().closed();
            tokio::pin!(closed);
            loop {
                tokio::select! {
                    _ = &mut closed => {
                        tracing::debug!(peer = %peer.to_hex(), generation, "connection closed; path events exited");
                        return;
                    },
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

    /// Fast path: send on an existing connection without touching relay
    /// candidates. Returns the packet when no open connection exists.
    pub async fn try_send_connected(
        &self,
        peer: PeerId,
        packet: Bytes,
    ) -> Result<(), Bytes> {
        let mut st = self.state.lock().await;
        st.active.insert(peer, Instant::now());
        if st.conns.get(&peer).is_some_and(|e| !e.conn.is_open()) {
            st.conns.remove(&peer);
        }
        if let Some(entry) = st.conns.get_mut(&peer) {
            entry.last_used = Instant::now();
            if entry.conn.send_datagram(packet).is_ok() {
                return Ok(());
            }
            return Ok(());
        }
        Err(packet)
    }

    /// Send a packet, queueing it and dialing the peer when necessary.
    pub async fn send_or_dial(
        self: &Arc<Self>,
        peer: PeerId,
        addrs: &[SocketAddr],
        coordinator: Option<SocketAddr>,
        relays: &[SocketAddr],
        packet: Bytes,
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
            if !relays.is_empty() {
                st.relays.insert(peer, relays.to_vec());
                for addr in relays.iter() {
                    if st.probe_addrs.len() >= 128 {
                        break;
                    }
                    st.probe_addrs.insert(*addr);
                }
            }
            if st.conns.get(&peer).is_some_and(|e| !e.conn.is_open()) {
                st.conns.remove(&peer);
            }
            if let Some(entry) = st.conns.get_mut(&peer) {
                entry.last_used = Instant::now();
                match entry.conn.send_datagram(packet) {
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
                q.push_back(packet);
                // Several packets can arrive while the handshake is already
                // in flight. Queue them, but keep exactly one dial per peer.
                st.dialing.insert(peer)
            }
        };
        if start_dial {
            tracing::info!(peer = %peer.to_hex(), "lazy dial on first packet");
            let me = Arc::clone(self);
            tokio::spawn(async move { me.dial_peer(peer).await });
        }
        true
    }

    pub async fn note_addrs(&self, peer: PeerId, addrs: &[SocketAddr]) {
        if addrs.is_empty() {
            return;
        }
        self.state.lock().await.addrs.insert(peer, addrs.to_vec());
    }

    fn strategy_for(
        &self,
        peer: PeerId,
        coordinator: Option<SocketAddr>,
        relays: &[SocketAddr],
    ) -> StrategyConfig {
        let mut strategy = StrategyConfig::default();
        let candidates = if relays.is_empty() {
            self.relay_pool.addresses()
        } else {
            relays.to_vec()
        };
        strategy.relay_addrs = self
            .relay_pool
            .order_candidates(candidates, self.endpoint.peer_id().0, peer.0);
        strategy.coordinator = coordinator;
        strategy
    }

    async fn dial_peer(self: Arc<Self>, peer: PeerId) {
        let candidates = {
            let st = self.state.lock().await;
            let mut candidates = st.addrs.get(&peer).cloned().unwrap_or_default();
            if let Some(remote) = st.peer_remote.get(&peer) {
                candidates.push(*remote);
            }
            order_candidates(&candidates)
        };
        let (coordinator, relays) = {
            let st = self.state.lock().await;
            (
                st.coordinators.get(&peer).copied(),
                st.relays.get(&peer).cloned().unwrap_or_default(),
            )
        };
        let (method, addr) = if candidates.is_empty() {
            tracing::debug!(
                peer = %peer.to_hex(),
                coordinator = ?coordinator,
                "no stable address; trying coordinator"
            );
            match self.try_coordinated_dial(peer).await {
                Ok(result) => result,
                Err(err) => {
                    self.dial_failed(peer, &format!("coordinated connect failed: {err}"))
                        .await;
                    return;
                }
            }
        } else {
            let strategy = self.strategy_for(peer, coordinator, &relays);
            tracing::debug!(
                peer = %peer.to_hex(),
                relay_count = self.relay_pool.len(),
                coordinator = ?coordinator,
                "dialing with fallback strategy"
            );
            let attempted = tokio::time::timeout(
                CONNECT_ATTEMPT_TIMEOUT,
                self.endpoint.connect_with_fallback_candidates(
                    candidates.clone(),
                    Some(strategy),
                    Some(peer),
                ),
            )
            .await;
            match attempted {
                Ok(Ok((_peer_conn, method))) => {
                    let method = format!("{:?}", method);
                    let addr = self
                        .endpoint
                        .get_quic_connection(&peer)
                        .ok()
                        .flatten()
                        .map(|conn| conn.remote_address())
                        .unwrap_or(candidates[0]);
                    (method, addr)
                }
                Ok(Err(err)) => {
                    tracing::debug!(
                        peer = %peer.to_hex(),
                        error = %err,
                        "stable dial failed; trying coordinator"
                    );
                    match self.try_coordinated_dial(peer).await {
                        Ok(result) => result,
                        Err(coord_err) => {
                            self.dial_failed(
                                peer,
                                &format!("stable: {err}; coordinated: {coord_err}"),
                            )
                            .await;
                            return;
                        }
                    }
                }
                Err(_) => {
                    tracing::debug!(
                        peer = %peer.to_hex(),
                        "stable dial timed out; trying coordinator"
                    );
                    match self.try_coordinated_dial(peer).await {
                        Ok(result) => result,
                        Err(coord_err) => {
                            self.dial_failed(
                                peer,
                                &format!("stable timed out; coordinated: {coord_err}"),
                            )
                            .await;
                            return;
                        }
                    }
                }
            }
        };
        if self.state.lock().await.suppressed.contains(&peer) {
            let _ = self.endpoint.disconnect(&peer).await;
            self.state.lock().await.dialing.remove(&peer);
            tracing::info!(peer = %peer.to_hex(), "dial cancelled by user disconnect");
            return;
        }
        let relay = is_relay_method(&method);
        let keep = self.state.lock().await.keep.contains(&peer);
        self.evict_for_capacity(peer, relay).await;
        match self.endpoint.get_quic_connection(&peer) {
            Ok(Some(conn)) => {
                tracing::info!(
                    peer = %peer.to_hex(),
                    addr = %addr,
                    method,
                            "fallback dial succeeded"
                );
                self.add_connection(peer, conn, keep, method).await;
            }
            Ok(None) => {
                self.dial_failed(peer, "connected but no QUIC handle").await;
            }
            Err(err) => {
                self.dial_failed(peer, &err.to_string()).await;
            }
        }
    }

    async fn try_coordinated_dial(
        &self,
        peer: PeerId,
    ) -> Result<(String, SocketAddr), String> {
        let attempted = tokio::time::timeout(
            CONNECT_ATTEMPT_TIMEOUT,
            self.endpoint.connect_peer(peer),
        )
        .await;
        match attempted {
            Ok(Ok(peer_conn)) => {
                let method = format!("{:?}", peer_conn.traversal_method);
                let addr = self
                    .endpoint
                    .get_quic_connection(&peer)
                    .ok()
                    .flatten()
                    .map(|conn| conn.remote_address())
                    .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], 0)));
                Ok((method, addr))
            }
            Ok(Err(err)) => Err(err.to_string()),
            Err(_) => Err("connect_peer timed out".to_owned()),
        }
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
            let mut st = self.state.lock().await;
            st.conns.remove(&victim);
        } else if over_limit {
            tracing::warn!(
                max_conn = self.max_conns,
                "max non-relay connections reached; no idle non-kept link to evict"
            );
        }
    }

    /// Set the coordinator/relay candidates used by the next manual dial.
    pub async fn set_dial_context(
        &self,
        peer: PeerId,
        coordinator: Option<SocketAddr>,
        relays: &[SocketAddr],
    ) {
        let mut st = self.state.lock().await;
        match coordinator {
            Some(addr) => {
                st.coordinators.insert(peer, addr);
            }
            None => {
                st.coordinators.remove(&peer);
            }
        }
        if relays.is_empty() {
            st.relays.remove(&peer);
        } else {
            st.relays.insert(peer, relays.to_vec());
            for addr in relays {
                if st.probe_addrs.len() >= 128 {
                    break;
                }
                st.probe_addrs.insert(*addr);
            }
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
            st.addrs.remove(&peer);
            st.coordinators.remove(&peer);
            st.relays.remove(&peer);
            st.peer_remote.remove(&peer);
            st.peer_observed.remove(&peer);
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
                    st.conns.retain(|_, entry| entry.conn.is_open());
                    let live: HashSet<PeerId> = st
                        .conns
                        .keys()
                        .copied()
                        .chain(st.keep.iter().copied())
                        .chain(st.active.keys().copied())
                        .chain(st.dialing.iter().copied())
                        .collect();
                    st.addrs.retain(|peer, _| live.contains(peer));
                    st.coordinators.retain(|peer, _| live.contains(peer));
                    st.relays.retain(|peer, _| live.contains(peer));
                    st.peer_remote.retain(|peer, _| live.contains(peer));
                    st.peer_observed.retain(|peer, _| live.contains(peer));
                    st.pending.retain(|peer, _| live.contains(peer));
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
            let mut addrs = st.addrs.get(&peer).cloned().unwrap_or_default();
            if let Some(remote) = st.peer_remote.get(&peer) {
                addrs.push(*remote);
            }
            addrs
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

    pub async fn dialing_peers(&self) -> HashSet<PeerId> {
        self.state.lock().await.dialing.clone()
    }

    pub fn spawn_relay_probes(self: &Arc<Self>) {
        let me = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                let mut relays = me.relay_pool.addresses();
                relays.extend(me.state.lock().await.probe_addrs.iter().copied());
                relays.sort();
                relays.dedup();
                for addr in relays {
                    let existing = {
                        let st = me.state.lock().await;
                        st.conns
                            .iter()
                            .find(|(_, entry)| {
                                entry.conn.is_open()
                                    && same_endpoint(entry.conn.remote_addr(), addr)
                            })
                            .map(|(peer, _)| *peer)
                    };
                    let (ok, rtt, loss) = if let Some(peer) = existing {
                        match me.endpoint.connection_metrics(&peer).await {
                            Some(metrics) => (true, metrics.rtt, metrics.packet_loss),
                            None => (false, None, 0.0),
                        }
                    } else {
                        let probe = tokio::time::timeout(
                            Duration::from_secs(3),
                            me.endpoint.connect_addr(addr),
                        )
                        .await;
                        match probe {
                            Ok(Ok(peer_conn)) => {
                                let peer = peer_conn.peer_id;
                                let metrics = me.endpoint.connection_metrics(&peer).await;
                                // A probe must never tear down a real seed or
                                // kept peer connection; addr comparison above
                                // can miss an IPv4-mapped representation.
                                let live = {
                                    let st = me.state.lock().await;
                                    st.keep.contains(&peer)
                                        || st
                                            .conns
                                            .get(&peer)
                                            .is_some_and(|entry| entry.conn.is_open())
                                };
                                if !live {
                                    let _ = me.endpoint.disconnect(&peer).await;
                                }
                                match metrics {
                                    Some(metrics) => (true, metrics.rtt, metrics.packet_loss),
                                    None => (true, None, 0.0),
                                }
                            }
                            _ => (false, None, 0.0),
                        }
                    };
                    me.relay_pool.record_probe(addr, rtt, loss, ok);
                    tracing::debug!(
                        %addr,
                        ok,
                        rtt_ms = rtt.map(|v| v.as_millis() as u64),
                        loss,
                        "relay probe"
                    );
                }
                tokio::time::sleep(Duration::from_secs(15)).await;
            }
        });
    }

    pub fn relay_order_for(&self, target: [u8; 32], relays: &[SocketAddr]) -> Vec<SocketAddr> {
        self.relay_pool
            .order_candidates(relays.to_vec(), self.endpoint.peer_id().0, target)
    }

    pub fn configured_relays(&self) -> Vec<SocketAddr> {
        self.relay_pool.addresses()
    }

    pub async fn is_connected(&self, peer: &PeerId) -> bool {
        self.state
            .lock()
            .await
            .conns
            .get(peer)
            .is_some_and(|e| e.conn.is_open())
    }

    /// Whether the user explicitly disconnected this peer and it must not be
    /// reconnected or app-relayed until an explicit connect.
    pub async fn is_suppressed(&self, peer: PeerId) -> bool {
        self.state.lock().await.suppressed.contains(&peer)
    }

    /// One best-effort direct/hole-punch attempt for a non-known peer that is
    /// currently using the application-level relay. Never uses MASQUE relay.
    pub async fn try_direct_probe(
        self: &Arc<Self>,
        peer: PeerId,
        addrs: &[SocketAddr],
        coordinator: Option<SocketAddr>,
    ) -> bool {
        if self.is_connected(&peer).await {
            return true;
        }
        if self.state.lock().await.suppressed.contains(&peer) {
            return false;
        }
        if addrs.is_empty() {
            return false;
        }
        let mut strategy = StrategyConfig::default();
        strategy.relay_enabled = false;
        strategy.coordinator = coordinator;
        strategy.max_holepunch_rounds = 3;
        strategy.ipv4_timeout = Duration::from_secs(8);
        strategy.ipv6_timeout = Duration::from_secs(8);
        strategy.holepunch_timeout = Duration::from_secs(8);
        let attempted = tokio::time::timeout(
            CONNECT_ATTEMPT_TIMEOUT,
            self.endpoint.connect_with_fallback_candidates(
                addrs.to_vec(),
                Some(strategy),
                Some(peer),
            ),
        )
        .await;
        match attempted {
            Ok(Ok((_conn, method))) => {
                let method = format!("{method:?}");
                let keep = self.state.lock().await.keep.contains(&peer);
                match self.endpoint.get_quic_connection(&peer) {
                    Ok(Some(conn)) => {
                        self.add_connection(peer, conn, keep, method.clone()).await;
                        tracing::info!(peer = %peer.to_hex(), method, "app relay direct probe succeeded");
                        true
                    }
                    Ok(None) => false,
                    Err(err) => {
                        tracing::debug!(peer = %peer.to_hex(), %err, "app relay direct probe missing connection");
                        false
                    }
                }
            }
            Ok(Err(err)) => {
                tracing::debug!(peer = %peer.to_hex(), %err, "app relay direct probe failed");
                false
            }
            Err(_) => {
                tracing::debug!(peer = %peer.to_hex(), "app relay direct probe timed out");
                false
            }
        }
    }
}

fn canonical_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6
            .to_ipv4_mapped()
            .map(IpAddr::V4)
            .unwrap_or(IpAddr::V6(v6)),
        IpAddr::V4(_) => ip,
    }
}

fn same_endpoint(a: SocketAddr, b: SocketAddr) -> bool {
    a.port() == b.port() && canonical_ip(a.ip()) == canonical_ip(b.ip())
}

pub(crate) fn is_relay_method(method: &str) -> bool {
    method.to_ascii_lowercase().contains("relay")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ipv4_mapped_endpoint_matches_plain_ipv4() {
        let plain: SocketAddr = "150.158.17.73:4010".parse().unwrap();
        let mapped: SocketAddr = "[::ffff:150.158.17.73]:4010".parse().unwrap();
        assert!(same_endpoint(plain, mapped));
        assert!(!same_endpoint(plain, "150.158.17.73:4011".parse().unwrap()));
    }
}

fn is_direct_method(method: &str) -> bool {
    method.to_ascii_lowercase().contains("direct")
}
