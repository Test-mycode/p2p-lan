//! Core lifecycle: spawn/stop, endpoint setup, initial join, data plane.

use crate::addrs::LocalAddrs;
use crate::command::{CoreCommand, RoomCommand};
use crate::config::{CoreConfig, RoomSpec};
use crate::identity;
use crate::node_auth::NodeAuth;
use crate::protocol::room_id;
use crate::registry::ConnectionRegistry;
use crate::room_manager::RoomManager;
use crate::status::{Phase, Status, StatusHandle, clear_error, set_error, set_phase};
use ant_quic::P2pEndpoint;
use anyhow::{Context, Result};
use saorsa_gossip::coordinator::{CoordinatorRoles, NatClass};
use saorsa_gossip::runtime::{GossipRuntime, GossipRuntimeBuilder};
use saorsa_gossip::transport::{
    GossipStreamType, GossipTransport, UdpTransportAdapter, UdpTransportAdapterConfig,
};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::{Notify, mpsc, watch};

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
    pub fn remove_room(&self, room: &str) {
        let _ = self.rooms.send(RoomCommand::Remove(room.to_owned()));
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
    let first_room = room_id(&specs[0].room, &specs[0].password);
    let room_hex: String = first_room.iter().map(|b| format!("{b:02x}")).collect();

    let identity = identity::load_or_generate()?;
    let mut known_peers = config.peers.clone();
    known_peers.sort();
    known_peers.dedup();
    // Seed connections are owned here, not by the transport's sequential
    // known-peer loop, so one dead seed cannot delay the others.
    let transport_config = UdpTransportAdapterConfig::new(config.listen, Vec::new())
        .with_keypair(
            identity.public_key().to_vec(),
            identity.secret_key().to_vec(),
        )
        .with_mdns_enabled(true)
        .with_mdns_namespace(format!("p2p-lan-{room_hex}"))
        .with_port_mapping_enabled(true);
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
    spawn_membership_sync(
        Arc::clone(&transport),
        Arc::clone(&gossip),
        Arc::clone(&auth),
    );
    spawn_seed_connectors(Arc::clone(&transport), known_peers);
    spawn_pubsub_pump(
        Arc::clone(&transport),
        Arc::clone(&gossip),
        Arc::clone(&auth),
    );
    let listen = endpoint.local_addr();
    let derived = derive_advertise(&config, &endpoint).await;
    let local_addrs = Arc::new(RwLock::new(LocalAddrs::new(
        listen,
        config.advertise,
        Some(derived),
        endpoint.all_external_addrs(),
    )));
    let self_addrs = local_addrs
        .read()
        .map(|a| a.candidates())
        .unwrap_or_default();
    publish_local_addrs(&status, &local_addrs);
    if config.wan_discovery {
        let publish = specs.iter().any(|spec| spec.tree_root);
        spawn_wan_discovery(
            Arc::clone(&gossip),
            Arc::clone(&transport),
            Arc::clone(&local_addrs),
            publish,
        );
    }
    tracing::info!(
        peer = %self_peer.to_hex(),
        ?listen,
        ?config.advertise,
        derived = %derived,
        addrs = ?self_addrs,
        "gossip endpoint ready"
    );
    spawn_local_addr_refresh(
        Arc::clone(&endpoint),
        Arc::clone(&local_addrs),
        Arc::clone(&status),
    );

    let (registry, inbound_rx) = ConnectionRegistry::new(
        Arc::clone(&endpoint),
        config.max_conn,
        std::time::Duration::from_secs(config.keepalive_secs),
    );
    registry.spawn_keepalive();
    registry.spawn_upgrades();
    spawn_inbound_registry(
        Arc::clone(&transport),
        Arc::clone(&endpoint),
        Arc::clone(&registry),
        Arc::clone(&auth),
    );

    let manager = RoomManager::new(
        Arc::clone(&gossip),
        Arc::clone(&auth),
        Arc::clone(&local_addrs),
        Arc::clone(&registry),
        inbound_rx,
        Arc::clone(&status),
        config.node_name.clone(),
        config.gossip_secs,
        !config.peers.is_empty(),
        config.peers.clone(),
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
        tokio::spawn(async move {
            let mut room_commands = room_commands;
            while let Some(command) = room_commands.recv().await {
                match command {
                    RoomCommand::Add(spec) => {
                        if manager.has_room(&spec.room).await {
                            tracing::warn!(room = %spec.room, "runtime room add ignored: duplicate");
                            continue;
                        }
                        match manager.add_room(&spec, None, false).await {
                            Ok(()) => tracing::info!(room = %spec.room, "runtime room added"),
                            Err(err) => {
                                tracing::warn!(room = %spec.room, %err, "runtime room add failed")
                            }
                        }
                    }
                    RoomCommand::Remove(room) => {
                        if manager.remove_room(&room).await {
                            tracing::info!(%room, "runtime room removed");
                        } else {
                            tracing::warn!(%room, "runtime room remove ignored: not found or primary");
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

fn spawn_pubsub_pump(
    transport: Arc<UdpTransportAdapter>,
    runtime: Arc<GossipRuntime>,
    auth: Arc<NodeAuth>,
) {
    tokio::spawn(async move {
        loop {
            match transport.receive_message().await {
                Ok((peer, stream, data)) => match stream {
                    GossipStreamType::PubSub => {
                        let pubsub = runtime.pubsub.read().await;
                        if let Err(err) = pubsub.handle_message(peer, data).await {
                            tracing::warn!(%err, "pubsub handle_message failed");
                        }
                    }
                    GossipStreamType::Membership => {
                        let membership = runtime.membership.read().await;
                        if let Err(err) = membership.dispatch_message(peer, data.as_ref()).await {
                            tracing::warn!(%err, "membership dispatch failed");
                        }
                    }
                    GossipStreamType::Bulk => {
                        if !auth.handle_bulk(peer, data.as_ref()).await {
                            tracing::debug!(%peer, "ignored non-auth bulk message");
                        }
                    }
                },
                Err(err) => {
                    tracing::warn!(%err, "gossip transport receiver ended");
                    break;
                }
            }
        }
    });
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

async fn derive_advertise(config: &CoreConfig, endpoint: &P2pEndpoint) -> SocketAddr {
    let port = endpoint
        .local_addr()
        .map(|a| a.port())
        .unwrap_or(config.listen.port());
    let target = config
        .peers
        .first()
        .copied()
        .unwrap_or_else(|| "1.1.1.1:80".parse().expect("literal address"));
    let ip = local_ip_toward(target).await.unwrap_or(Ipv4Addr::LOCALHOST);
    SocketAddr::new(IpAddr::V4(ip), port)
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
        s.observed_addrs = local.observed.iter().map(|a| a.to_string()).collect();
    }
}

fn spawn_local_addr_refresh(
    endpoint: Arc<P2pEndpoint>,
    local_addrs: Arc<RwLock<LocalAddrs>>,
    status: StatusHandle,
) {
    tokio::spawn(async move {
        loop {
            let observed = endpoint.all_external_addrs();
            let listen = endpoint.local_addr();
            let changed = {
                let Ok(mut local) = local_addrs.write() else {
                    return;
                };
                let listen_changed = local.listen != listen;
                local.listen = listen;
                let observed_changed = local.replace_observed(observed);
                listen_changed || observed_changed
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

fn spawn_wan_discovery(
    gossip: Arc<GossipRuntime>,
    transport: Arc<UdpTransportAdapter>,
    local_addrs: Arc<RwLock<LocalAddrs>>,
    publish: bool,
) {
    if publish {
        let gossip = Arc::clone(&gossip);
        let local_addrs = Arc::clone(&local_addrs);
        tokio::spawn(async move {
            loop {
                let endpoints: Vec<SocketAddr> = local_addrs
                    .read()
                    .map(|a| {
                        a.candidates()
                            .into_iter()
                            .filter(|addr| !addr.ip().is_unspecified())
                            .collect()
                    })
                    .unwrap_or_default();
                if !endpoints.is_empty() {
                    let roles = CoordinatorRoles {
                        coordinator: true,
                        reflector: true,
                        rendezvous: false,
                        relay: false,
                    };
                    if let Err(err) = gossip
                        .coordinator
                        .publish_coordinator_advert(roles, endpoints, NatClass::Unknown, 60_000)
                        .await
                    {
                        tracing::warn!(%err, "publish coordinator advert failed");
                    }
                }
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
        });
    }

    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(15)).await;
            match gossip.coordinator.find_coordinators_via_foaf(2, 3).await {
                Ok(adverts) => {
                    for advert in adverts {
                        for hint in advert.addr_hints {
                            let local: Vec<SocketAddr> = local_addrs
                                .read()
                                .map(|a| a.candidates())
                                .unwrap_or_default();
                            if hint.addr.ip().is_unspecified() || local.contains(&hint.addr) {
                                continue;
                            }
                            match transport.dial_bootstrap(hint.addr).await {
                                Ok(peer) => {
                                    tracing::info!(addr = %hint.addr, %peer, "WAN coordinator connected")
                                }
                                Err(err) => tracing::debug!(
                                    addr = %hint.addr,
                                    %err,
                                    "WAN coordinator dial failed"
                                ),
                            }
                        }
                    }
                }
                Err(err) => tracing::debug!(%err, "coordinator discovery failed"),
            }
        }
    });
}

fn spawn_seed_connectors(transport: Arc<UdpTransportAdapter>, seeds: Vec<SocketAddr>) {
    for (index, seed) in seeds.into_iter().enumerate() {
        let transport = Arc::clone(&transport);
        tokio::spawn(async move {
            let mut backoff = Duration::from_secs(1);
            loop {
                let connected = transport
                    .connected_peers()
                    .await
                    .iter()
                    .any(|(_, addr)| *addr == seed);
                if !connected {
                    match transport.dial_bootstrap(seed).await {
                        Ok(peer) => {
                            tracing::info!(%seed, %peer, "seed connected");
                            backoff = Duration::from_secs(1);
                        }
                        Err(err) => {
                            tracing::warn!(%seed, %err, "seed connect failed");
                            backoff = (backoff * 2).min(Duration::from_secs(30));
                        }
                    }
                }
                tokio::time::sleep(backoff + Duration::from_millis(index as u64 * 250)).await;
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
