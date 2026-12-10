//! Core lifecycle: spawn/stop, endpoint setup, initial join, data plane.

use crate::addrs::{LocalAddrs, filter_observed};
use crate::command::{CoreCommand, RoomCommand};
use crate::config::{CoreConfig, RoomSpec, parse_cidr};
use crate::netinfo;
use crate::identity;
use crate::node_auth::NodeAuth;
use crate::registry::ConnectionRegistry;
use crate::relay_pool::RelayDirectory;
use crate::room_manager::RoomManager;
use crate::status::{Phase, Status, StatusHandle, clear_error, set_error, set_phase};
use ant_quic::P2pEndpoint;
use anyhow::{Context, Result};
use saorsa_gossip::runtime::{GossipRuntime, GossipRuntimeBuilder};
use saorsa_gossip::transport::{GossipTransport, UdpTransportAdapter, UdpTransportAdapterConfig};
use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::{Mutex, Notify, mpsc, watch};

pub struct CoreHandle {
    pub status: StatusHandle,
    shutdown: watch::Sender<bool>,
    reconnect: Arc<Notify>,
    commands: mpsc::UnboundedSender<CoreCommand>,
    rooms: mpsc::UnboundedSender<RoomCommand>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl CoreHandle {
    pub fn stop(&mut self) {
        let _ = self.shutdown.send(true);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }

    pub fn reconnect(&self) {
        self.reconnect.notify_one();
    }

    /// Pin a peer by its hex PeerId; the core connects now and keeps retrying.
    pub fn connect_peer(&self, peer_hex: &str) {
        let _ = self
            .commands
            .send(CoreCommand::Connect(peer_hex.to_owned()));
    }

    /// Unpin and disconnect a peer by its hex PeerId.
    pub fn disconnect_peer(&self, peer_hex: &str) {
        let _ = self
            .commands
            .send(CoreCommand::Disconnect(peer_hex.to_owned()));
    }

    /// Add a room to the running core. Fails silently if the core has stopped.
    pub fn add_room(&self, spec: RoomSpec) {
        let _ = self.rooms.send(RoomCommand::Add(spec));
    }

    /// Remove a non-primary room at runtime.
    pub fn remove_room(&self, room_id: [u8; 32]) {
        let _ = self.rooms.send(RoomCommand::Remove(room_id));
    }

    /// Attach the TUN data plane to a room that was started with
    /// `RoomSpec::defer_tun`. Android calls this after VpnService returns the
    /// assigned interface descriptor.
    pub fn attach_tun(&self, room_id: [u8; 32]) -> anyhow::Result<()> {
        self.rooms
            .send(RoomCommand::AttachTun(room_id))
            .map_err(|_| anyhow::anyhow!("core stopped before TUN attach"))
    }

    pub fn is_running(&self) -> bool {
        self.thread.as_ref().is_some_and(|t| !t.is_finished())
    }
}

impl Drop for CoreHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Spawn the core on a dedicated thread. The GUI uses this; the CLI uses
/// `run_core` directly in its async runtime.
pub fn spawn_core(config: CoreConfig) -> Result<CoreHandle> {
    config.validate()?;
    let status: StatusHandle = Arc::new(RwLock::new(Status {
        phase: Phase::Joining,
        ..Default::default()
    }));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let reconnect = Arc::new(Notify::new());
    let (command_tx, command_rx) = mpsc::unbounded_channel();
    let (room_tx, room_rx) = mpsc::unbounded_channel();
    let status_thread = Arc::clone(&status);
    let reconnect_thread = Arc::clone(&reconnect);

    let thread = std::thread::Builder::new()
        .name("p2p-lan-core".to_owned())
        .spawn(move || {
            let runtime = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(err) => {
                    set_error(&status_thread, format!("创建 tokio runtime 失败: {err}"));
                    return;
                }
            };
            if let Err(err) = runtime.block_on(run_core(
                config,
                Arc::clone(&status_thread),
                shutdown_rx,
                reconnect_thread,
                command_rx,
                room_rx,
            )) {
                set_error(&status_thread, format!("{err:#}"));
            } else {
                set_phase(&status_thread, Phase::Stopped);
            }
        })?;

    Ok(CoreHandle {
        status,
        shutdown: shutdown_tx,
        reconnect,
        commands: command_tx,
        rooms: room_tx,
        thread: Some(thread),
    })
}

pub async fn run_core(
    config: CoreConfig,
    status: StatusHandle,
    shutdown: watch::Receiver<bool>,
    _reconnect: Arc<Notify>,
    commands: mpsc::UnboundedReceiver<CoreCommand>,
    room_commands: mpsc::UnboundedReceiver<RoomCommand>,
) -> Result<()> {
    config.validate()?;
    set_phase(&status, Phase::Joining);

    let specs = config.room_specs();

    let identity = identity::load_or_generate()?;
    let mut known_peers = config.peers.clone();
    known_peers.sort_by(|a, b| {
        b.is_ipv6()
            .cmp(&a.is_ipv6())
            .then_with(|| a.cmp(b))
    });
    known_peers.dedup();
    // Seed connections are owned here, not by the transport's sequential
    // known-peer loop, so one dead seed cannot delay the others.
    let transport_config = UdpTransportAdapterConfig::new(config.listen, Vec::new()).with_keypair(
        identity.public_key().to_vec(),
        identity.secret_key().to_vec(),
    );
    let transport = Arc::new(
        UdpTransportAdapter::with_config(transport_config, None)
            .await
            .context("create gossip transport")?,
    );
    let gossip = Arc::new(
        GossipRuntimeBuilder::new()
            .identity(identity)
            .with_transport(Arc::clone(&transport))
            .build()
            .await
            .context("create gossip runtime")?,
    );
    let endpoint: Arc<P2pEndpoint> = Arc::clone(transport.node().inner_endpoint());
    let self_peer = endpoint.peer_id();
    let auth = NodeAuth::new(
        Arc::clone(&transport),
        self_peer.0,
        config.node_password.clone(),
    );
    auth.spawn();
    gossip.set_bulk_handler(auth.clone()).await;
    let runtime_handle = gossip.start().context("start gossip receive loop")?;
    spawn_membership_sync(
        Arc::clone(&transport),
        Arc::clone(&gossip),
        Arc::clone(&auth),
    );
    let blocked_observed_ips: Arc<HashSet<IpAddr>> = Arc::new(
        config
            .peers
            .iter()
            .chain(config.relay_nodes.iter())
            .map(|addr| addr.ip())
            .collect(),
    );
    spawn_seed_connectors(Arc::clone(&transport), known_peers);
    let listen = endpoint.local_addr();
    let derived = derive_advertise(&config, &endpoint).await;
    let excluded_subnets: Vec<(Ipv4Addr, u8)> = config
        .room_specs()
        .iter()
        .filter_map(|spec| parse_cidr(&spec.subnet).ok())
        .collect();
    let physical = listen
        .map(|addr| netinfo::physical_ipv4_endpoints(addr.port(), &excluded_subnets))
        .unwrap_or_default();
    let local_addrs = Arc::new(RwLock::new(LocalAddrs::new(
        listen,
        config.advertise,
        derived,
        physical,
        filter_observed(endpoint.all_external_addrs(), &blocked_observed_ips),
    )));
    let self_addrs = local_addrs
        .read()
        .map(|a| a.candidates())
        .unwrap_or_default();
    publish_local_addrs(&status, &local_addrs);
    if config.wan_discovery {
        tracing::warn!(
            "--wan-discovery is temporarily disabled: coordinator FOAF \
             competes with the GossipRuntime receive loop; waiting upstream"
        );
    }
    tracing::info!(
        peer = %self_peer.to_hex(),
        ?listen,
        ?config.advertise,
        ?derived,
        addrs = ?self_addrs,
        "gossip endpoint ready"
    );
    spawn_local_addr_refresh(
        Arc::clone(&endpoint),
        Arc::clone(&local_addrs),
        Arc::clone(&status),
        Arc::clone(&blocked_observed_ips),
        excluded_subnets,
    );

    let (registry, inbound_rx) = ConnectionRegistry::new(
        Arc::clone(&endpoint),
        config.max_conn,
        std::time::Duration::from_secs(config.keepalive_secs),
        config.relay_nodes.clone(),
    );
    registry.spawn_keepalive();
    registry.spawn_upgrades();
    registry.spawn_relay_probes();
    spawn_inbound_registry(
        Arc::clone(&transport),
        Arc::clone(&endpoint),
        Arc::clone(&registry),
        Arc::clone(&auth),
    );

    let relay_dir = Arc::new(Mutex::new(RelayDirectory::default()));
    let local_relay = config
        .advertise
        .filter(|_| endpoint.relay_service_enabled());
    let manager = RoomManager::new(
        Arc::clone(&gossip),
        Arc::clone(&auth),
        Arc::clone(&local_addrs),
        Arc::clone(&registry),
        inbound_rx,
        relay_dir,
        local_relay,
        config.relay_nodes.clone(),
        Arc::clone(&status),
        config.node_name.clone(),
        config.gossip_secs,
        !config.peers.is_empty(),
        config.peers.clone(),
        shutdown.clone(),
    );
    let mut commands = Some(commands);
    for (index, spec) in specs.iter().enumerate() {
        manager
            .add_room(
                spec,
                if index == 0 { commands.take() } else { None },
                index == 0,
            )
            .await?;
    }
    {
        let manager = Arc::clone(&manager);
        let status = Arc::clone(&status);
        tokio::spawn(async move {
            let mut room_commands = room_commands;
            while let Some(command) = room_commands.recv().await {
                match command {
                    RoomCommand::Add(spec) => {
                        match manager.add_room(&spec, None, false).await {
                            Ok(()) => tracing::info!(room = %spec.room, "runtime room added"),
                            Err(err) => {
                                tracing::warn!(room = %spec.room, %err, "runtime room add failed");
                                set_error(&status, format!("加入房间 {} 失败: {err:#}", spec.room));
                            }
                        }
                    }
                    RoomCommand::Remove(room) => {
                        let room_hex = crate::protocol::room_hex(&room);
                        if manager.remove_room(room).await {
                            tracing::info!(room = %room_hex, "runtime room removed");
                        } else {
                            tracing::warn!(room = %room_hex, "runtime room remove ignored: not found or primary");
                        }
                    }
                    RoomCommand::AttachTun(room) => {
                        let room_hex = crate::protocol::room_hex(&room);
                        match manager.attach_tun(room).await {
                            Ok(()) => {
                                clear_error(&status);
                                tracing::info!(room = %room_hex, "runtime TUN attached");
                            }
                            Err(err) => {
                                set_error(&status, format!("附加 TUN 失败: {err:#}"));
                                tracing::warn!(room = %room_hex, %err, "runtime TUN attach failed");
                            }
                        }
                    }
                }
            }
        });
    }
    manager.spawn_dispatcher();
    set_phase(&status, Phase::Online);
    clear_error(&status);
    if let Some(path) = config.status_json.clone() {
        spawn_status_json(path, Arc::clone(&status));
    }

    wait_shutdown(shutdown).await;
    runtime_handle.shutdown().await;
    #[cfg(target_os = "android")]
    crate::clear_android_tun_fd();
    set_phase(&status, Phase::Stopped);
    Ok(())
}

async fn wait_shutdown(mut rx: watch::Receiver<bool>) {
    loop {
        if *rx.borrow() {
            return;
        }
        if rx.changed().await.is_err() {
            return;
        }
    }
}

fn spawn_membership_sync(
    transport: Arc<UdpTransportAdapter>,
    runtime: Arc<GossipRuntime>,
    auth: Arc<NodeAuth>,
) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let connected: Vec<_> = transport
                .connected_peers()
                .await
                .into_iter()
                .map(|(peer, _)| peer)
                .filter(|peer| auth.is_admitted(peer))
                .collect();
            let membership = runtime.membership.read().await;
            let active: std::collections::HashSet<_> =
                membership.active_view().into_iter().collect();
            for peer in connected {
                if !active.contains(&peer) {
                    if let Err(err) = membership.add_active(peer).await {
                        tracing::warn!(%err, "membership add_active failed");
                    }
                }
            }
        }
    });
}

async fn derive_advertise(config: &CoreConfig, endpoint: &P2pEndpoint) -> Option<SocketAddr> {
    let port = endpoint
        .local_addr()
        .map(|a| a.port())
        .unwrap_or(config.listen.port());
    let target = config
        .peers
        .first()
        .copied()
        .unwrap_or_else(|| "1.1.1.1:80".parse().expect("literal address"));
    let ip = local_ip_toward(target).await?;
    Some(SocketAddr::new(IpAddr::V4(ip), port))
}

async fn local_ip_toward(target: SocketAddr) -> Option<Ipv4Addr> {
    let sock = tokio::net::UdpSocket::bind("0.0.0.0:0").await.ok()?;
    sock.connect(target).await.ok()?;
    match sock.local_addr().ok()? {
        SocketAddr::V4(addr) => Some(*addr.ip()),
        _ => None,
    }
}

fn publish_local_addrs(status: &StatusHandle, addrs: &RwLock<LocalAddrs>) {
    let Ok(local) = addrs.read() else {
        return;
    };
    if let Ok(mut s) = status.write() {
        s.listen_addr = local.listen.map(|a| a.to_string());
        s.advertise_addr = local.advertise.map(|a| a.to_string());
        s.derived_addr = local.derived.map(|a| a.to_string());
        s.physical_addrs = local.physical.iter().map(|a| a.to_string()).collect();
        s.observed_addrs = local.observed.iter().map(|a| a.to_string()).collect();
    }
}

fn spawn_local_addr_refresh(
    endpoint: Arc<P2pEndpoint>,
    local_addrs: Arc<RwLock<LocalAddrs>>,
    status: StatusHandle,
    blocked_ips: Arc<HashSet<IpAddr>>,
    excluded_subnets: Vec<(Ipv4Addr, u8)>,
) {
    tokio::spawn(async move {
        loop {
            let observed = filter_observed(endpoint.all_external_addrs(), &blocked_ips);
            let listen = endpoint.local_addr();
            let physical = listen
                .map(|addr| netinfo::physical_ipv4_endpoints(addr.port(), &excluded_subnets))
                .unwrap_or_default();
            let changed = {
                let Ok(mut local) = local_addrs.write() else {
                    return;
                };
                let listen_changed = local.listen != listen;
                local.listen = listen;
                let observed_changed = local.replace_observed(observed);
                let physical_changed = local.replace_physical(physical);
                listen_changed || observed_changed || physical_changed
            };
            if changed {
                publish_local_addrs(&status, &local_addrs);
                let candidates = local_addrs
                    .read()
                    .map(|a| a.candidates())
                    .unwrap_or_default();
                tracing::info!(addrs = ?candidates, "local address hints updated");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
}

fn spawn_seed_connectors(transport: Arc<UdpTransportAdapter>, seeds: Vec<SocketAddr>) {
    for (index, seed) in seeds.into_iter().enumerate() {
        let transport = Arc::clone(&transport);
        tokio::spawn(async move {
            let mut backoff = Duration::from_secs(1);
            // Let the IPv6-first list get a head start; dual-stack seeds then
            // discover the same PeerId and stop dialing independently.
            tokio::time::sleep(Duration::from_millis(index as u64 * 250)).await;
            loop {
                // `connected_peers()` exposes synthetic transport addresses,
                // not the configured seed SocketAddr. Compare the PeerId that
                // `dial_bootstrap` associated with this seed instead; matching
                // on SocketAddr made a healthy seed look offline forever.
                let connected = match transport.get_bootstrap_peer_id(seed).await {
                    Some(peer) => transport
                        .connected_peers()
                        .await
                        .iter()
                        .any(|(connected_peer, _)| *connected_peer == peer),
                    None => false,
                };
                let wait = if connected {
                    Duration::from_secs(5)
                } else {
                    match transport.dial_bootstrap(seed).await {
                        Ok(peer) => {
                            tracing::info!(%seed, %peer, "seed connected");
                            backoff = Duration::from_secs(1);
                            Duration::from_secs(5)
                        }
                        Err(err) => {
                            tracing::warn!(%seed, %err, "seed connect failed");
                            backoff = (backoff * 2).min(Duration::from_secs(30));
                            backoff
                        }
                    }
                };
                tokio::time::sleep(wait).await;
            }
        });
    }
}

fn spawn_inbound_registry(
    transport: Arc<UdpTransportAdapter>,
    endpoint: Arc<P2pEndpoint>,
    registry: Arc<ConnectionRegistry>,
    auth: Arc<NodeAuth>,
) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            for (gossip_peer, _) in transport.connected_peers().await {
                if !auth.is_admitted(&gossip_peer) {
                    continue;
                }
                let peer = ant_quic::PeerId(gossip_peer.to_bytes());
                if registry.is_connected(&peer).await {
                    continue;
                }
                match endpoint.get_quic_connection(&peer) {
                    Ok(Some(conn)) => {
                        registry
                            .add_connection(peer, conn, true, "inbound".to_owned())
                            .await;
                    }
                    Ok(None) => {}
                    Err(err) => {
                        tracing::debug!(%err, peer = %peer.to_hex(), "inbound QUIC handle missing")
                    }
                }
            }
        }
    });
}

fn spawn_status_json(path: std::path::PathBuf, status: StatusHandle) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let bytes = match status.read() {
                Ok(s) => serde_json::to_vec_pretty(&*s).ok(),
                Err(_) => None,
            };
            let Some(bytes) = bytes else {
                continue;
            };
            let tmp = path.with_extension("tmp");
            let _ = std::fs::write(&tmp, bytes);
            let _ = std::fs::remove_file(&path);
            let _ = std::fs::rename(&tmp, &path);
        }
    });
}
