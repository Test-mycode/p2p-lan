//! Per-room TUN and outbound path over the shared ConnectionRegistry.

use crate::command::{CoreCommand, parse_peer_hex};
use crate::config::RoomSpec;
use crate::netcfg;
use crate::protocol::Roster;
use crate::registry::{ConnectionRegistry, is_relay_method};
use crate::relay_pool::RelayDirectory;
use crate::room_pubsub::RoomPubSub;
use crate::room::RoomCtx;
use crate::status::{MemberStatus, RoomStatus, StatusHandle};
use crate::tree::TreeState;
use anyhow::{Result, bail};
use bytes::Bytes;
use smallvec::SmallVec;
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, mpsc};

#[cfg(target_os = "android")]
use crate::tun_android::AndroidTun as Tun;
#[cfg(target_os = "linux")]
use crate::tun_linux::LinuxTun as Tun;
#[cfg(windows)]
use crate::tun_win::WintunTun as Tun;

#[derive(Clone)]
pub(crate) struct RoomHandle {
    pub room: String,
    pub ctx: RoomCtx,
    pub roster: Arc<Mutex<Roster>>,
    pub tun_tx: mpsc::Sender<Bytes>,
    pub tasks: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    pub primary: bool,
    pub(crate) spec: RoomSpec,
    assigned: Ipv4Addr,
    plane: Arc<RoomDataPlane>,
    tun: Arc<Mutex<Option<Arc<Tun>>>>,
    pub(crate) control: Arc<RoomPubSub>,
}

impl RoomHandle {
    pub async fn attach_tun(&self) -> Result<()> {
        if self.spec.relay_only {
            bail!("relay-only room cannot attach a TUN");
        }
        let mut slot = self.tun.lock().await;
        if slot.is_some() {
            bail!("TUN already attached for room {}", self.room);
        }
        let tun = match Tun::open(&self.spec.tun_name, self.assigned, self.spec.mtu) {
            Ok(tun) => tun,
            Err(err) => {
                clear_pending_tun();
                return Err(err);
            }
        };
        netcfg::configure_route(&tun.name, self.ctx.net, self.ctx.net_len)?;
        let (mut tun_rx, reader_task) = tun.spawn_reader()?;
        self.tasks.lock().await.push(reader_task);
        tracing::info!(
            room = %self.room,
            name = %tun.name,
            ip = %self.assigned,
            mtu = self.spec.mtu,
            "TUN attached"
        );
        let tun = Arc::new(tun);
        *slot = Some(Arc::clone(&tun));
        drop(slot);
        let plane = Arc::clone(&self.plane);
        let task = tokio::spawn(async move {
            while let Some(packet) = tun_rx.recv().await {
                plane.send_packet(packet).await;
            }
            tracing::warn!(room = %plane.room, "TUN reader ended");
        });
        self.tasks.lock().await.push(task);
        Ok(())
    }

    pub async fn abort_tasks(&self) {
        let tasks: Vec<_> = self.tasks.lock().await.drain(..).collect();
        for task in tasks {
            task.abort();
            let _ = task.await;
        }
    }
}

pub(crate) fn ipv4_src(packet: &[u8]) -> Option<Ipv4Addr> {
    if packet.len() < 20 || packet[0] >> 4 != 4 {
        return None;
    }
    Some(Ipv4Addr::new(
        packet[12], packet[13], packet[14], packet[15],
    ))
}

pub(crate) fn ipv4_dst(packet: &[u8]) -> Option<Ipv4Addr> {
    if packet.len() < 20 || packet[0] >> 4 != 4 {
        return None;
    }
    Some(Ipv4Addr::new(
        packet[16], packet[17], packet[18], packet[19],
    ))
}

fn clear_pending_tun() {
    #[cfg(target_os = "android")]
    crate::tun_android::clear_fd();
}

struct RoomDataPlane {
    room: String,
    roster: Arc<Mutex<Roster>>,
    registry: Arc<ConnectionRegistry>,
    tree: Arc<Mutex<TreeState>>,
    relay_dir: Arc<Mutex<RelayDirectory>>,
    local_ip: Ipv4Addr,
}

impl RoomDataPlane {
    /// Meeting relay and hole-punch coordinator for a target peer.
    async fn dial_context(
        &self,
        peer: ant_quic::PeerId,
        addrs: &[std::net::SocketAddr],
    ) -> (Option<std::net::SocketAddr>, SmallVec<[std::net::SocketAddr; 4]>) {
        let self_peer = self.registry.endpoint.peer_id().0;
        let mut relays: SmallVec<[std::net::SocketAddr; 4]> =
            self.registry.configured_relays().into();
        relays.extend(
            self.relay_dir
                .lock()
                .await
                .endpoints(&[self_peer, peer.0]),
        );
        let ordered_relays = self.registry.relay_order_for(peer.0, &relays);
        // Prefer the shared MASQUE meeting relay as the punch coordinator.
        // It is selected by the same pair hash on both ends, so both sides
        // coordinate through one node and data later uses a MASQUE relay.
        let shared_relay = ordered_relays
            .first()
            .copied()
            .filter(|addr| !addrs.contains(addr));
        let coordinator = if shared_relay.is_some() {
            shared_relay
        } else {
            let coordinator_peer = {
                let tree = self.tree.lock().await;
                tree.relay_coordinator(Instant::now())
            };
            match coordinator_peer {
                Some(coord_peer)
                    if coord_peer != peer.0
                        && coord_peer != self.registry.endpoint.peer_id().0 =>
                {
                    let coord_id = ant_quic::PeerId(coord_peer);
                    if let Ok(Some(conn)) = self.registry.endpoint.get_quic_connection(&coord_id) {
                        Some(conn.remote_address())
                    } else {
                        let roster = self.roster.lock().await;
                        roster.get(&coord_id).and_then(|m| m.addrs.first().copied())
                    }
                }
                _ => None,
            }
        };
        (coordinator, ordered_relays.into_iter().collect())
    }

    async fn send_packet(self: &Arc<Self>, packet: Bytes) {
        let Some(dst) = ipv4_dst(&packet) else {
            return;
        };
        if dst == self.local_ip {
            return;
        }
        let member = {
            let roster = self.roster.lock().await;
            roster.lookup_ip_addrs(dst)
        };
        let Some((peer, addrs)) = member else {
            tracing::debug!(%dst, room = %self.room, "no roster entry for destination; dropped");
            return;
        };
        // Connected fast path: do not build relay candidates or sort them for
        // a packet that merely rides an existing QUIC connection.
        let packet = match self.registry.try_send_connected(peer, packet).await {
            Ok(()) => return,
            Err(packet) => packet,
        };
        let (coordinator, relays) = self.dial_context(peer, &addrs).await;
        tracing::debug!(
            %dst,
            %peer,
            ?coordinator,
            bytes = packet.len(),
            "room outbound packet"
        );
        // The registry queues this packet if there is no connection yet and
        // starts a Direct/HolePunch/MASQUE dial. There is no application-level
        // tree relay on the data path.
        self.registry
            .send_or_dial(peer, &addrs, coordinator, &relays, packet)
            .await;
    }

}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn start(
    spec: &RoomSpec,
    ctx: RoomCtx,
    registry: Arc<ConnectionRegistry>,
    roster: Arc<Mutex<Roster>>,
    tree: Arc<Mutex<TreeState>>,
    relay_dir: Arc<Mutex<RelayDirectory>>,
    control: Arc<RoomPubSub>,
    assigned: Ipv4Addr,
    status: StatusHandle,
    primary: bool,
    commands: Option<mpsc::UnboundedReceiver<CoreCommand>>,
) -> Result<RoomHandle> {
    let (tun_tx, mut tun_out_rx) = mpsc::channel::<Bytes>(1024);
    let tasks = Arc::new(Mutex::new(Vec::new()));
    let tun_slot: Arc<Mutex<Option<Arc<Tun>>>> = Arc::new(Mutex::new(None));
    let plane = Arc::new(RoomDataPlane {
        room: spec.room.clone(),
        roster: Arc::clone(&roster),
        registry: Arc::clone(&registry),
        tree: Arc::clone(&tree),
        relay_dir: Arc::clone(&relay_dir),
        local_ip: assigned,
    });

    {
        let tun_slot = Arc::clone(&tun_slot);
        let task = tokio::spawn(async move {
            while let Some(packet) = tun_out_rx.recv().await {
                let tun = tun_slot.lock().await.clone();
                if let Some(tun) = tun
                    && let Err(err) = tun.send(&packet).await
                {
                    tracing::warn!(%err, "TUN write failed");
                }
            }
        });
        tasks.lock().await.push(task);
    }

    if let Some(mut commands) = commands {
        let plane = Arc::clone(&plane);
        let task = tokio::spawn(async move {
            while let Some(cmd) = commands.recv().await {
                match cmd {
                    CoreCommand::Connect(hex) => match parse_peer_hex(&hex) {
                        Some(peer) => {
                            let addrs = plane
                                .roster
                                .lock()
                                .await
                                .get(&peer)
                                .map(|m| m.addrs.clone())
                                .unwrap_or_default();
                            if addrs.is_empty() {
                                tracing::warn!(peer = %peer.to_hex(), "connect requested without addresses");
                            }
                            // The manually-triggered dial must use the same
                            // meeting relay/coordinator discovery as the data
                            // path; otherwise it can only try direct/relay and
                            // never starts hole punching.
                            let (coordinator, relays) =
                                plane.dial_context(peer, &addrs).await;
                            plane
                                .registry
                                .set_dial_context(peer, coordinator, &relays)
                                .await;
                            plane.registry.keep_peer(peer, &addrs).await;
                        }
                        None => tracing::warn!(%hex, "invalid peer id from UI"),
                    },
                    CoreCommand::Disconnect(hex) => match parse_peer_hex(&hex) {
                        Some(peer) => plane.registry.unkeep_peer(peer).await,
                        None => tracing::warn!(%hex, "invalid peer id from UI"),
                    },
                }
            }
        });
        tasks.lock().await.push(task);
    }

    {
        let status = Arc::clone(&status);
        let registry = Arc::clone(&registry);
        let roster = Arc::clone(&roster);
        let room = spec.room.clone();
        let tun_slot = Arc::clone(&tun_slot);
        let tree_status = Arc::clone(&tree);
        let self_peer = ctx.self_peer.0;
        let room_id_hex = crate::protocol::room_hex(&ctx.room);
        let task = tokio::spawn(async move {
            let mut ticks = 0u64;
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let methods = registry.conn_methods().await;
                let kept = registry.keep_peers().await;
                let dialing = registry.dialing_peers().await;
                let members = roster.lock().await.members();
                let tree = tree_status.lock().await;
                let member_status: Vec<MemberStatus> = members
                    .iter()
                    .map(|m| {
                        let peer = m.peer_id();
                        let method = methods.get(&peer);
                        let connected = method.is_some();
                        let tree_routed = !connected
                            && peer.0 != self_peer
                            && tree.route_next_hop(self_peer, peer.0).is_some();
                        MemberStatus {
                            peer: peer.to_hex(),
                            name: m.name.clone(),
                            ip: m.ip.to_string(),
                            addrs: m.addrs.iter().map(|a| a.to_string()).collect(),
                            connected,
                            // A control-tree route is not an actual relay path.
                            relayed: method.is_some_and(|method| is_relay_method(method)),
                            tree_routed,
                            dialing: dialing.contains(&peer),
                            kept: kept.contains(&peer),
                            method: method.cloned(),
                        }
                    })
                    .collect();
                let connections = methods.len();
                let tree = status
                    .read()
                    .ok()
                    .and_then(|s| {
                        s.rooms
                            .iter()
                            .find(|r| r.room_id == room_id_hex)
                            .map(|r| r.tree.clone())
                    })
                    .unwrap_or_default();
                let tun_attached = tun_slot.lock().await.is_some();
                let room_status = RoomStatus {
                    room: room.clone(),
                    room_id: room_id_hex.clone(),
                    assigned: Some(assigned),
                    tun_attached,
                    connections,
                    members: member_status.clone(),
                    tree,
                };
                if let Ok(mut s) = status.write() {
                    if let Some(existing) = s.rooms.iter_mut().find(|r| r.room_id == room_id_hex) {
                        *existing = room_status;
                    } else {
                        s.rooms.push(room_status);
                    }
                    s.rooms.sort_by(|a, b| a.room.cmp(&b.room));
                    if primary {
                        s.assigned = Some(assigned);
                        s.tun_attached = tun_attached;
                        s.connections = connections;
                        s.members = member_status;
                    }
                }
                ticks += 1;
                if ticks % 10 == 0 {
                    tracing::info!(room = %room, %assigned, connections, members = members.len(), "status");
                }
            }
        });
        tasks.lock().await.push(task);
    }

    let handle = RoomHandle {
        room: spec.room.clone(),
        ctx,
        roster,
        tun_tx,
        tasks,
        primary,
        spec: spec.clone(),
        assigned,
        plane: Arc::clone(&plane),
        tun: Arc::clone(&tun_slot),
        control,
    };
    if !spec.relay_only && !spec.defer_tun {
        if let Err(err) = handle.attach_tun().await {
            handle.abort_tasks().await;
            return Err(err);
        }
    } else if spec.defer_tun {
        tracing::info!(room = %spec.room, %assigned, "TUN deferred until explicit attach");
    }
    Ok(handle)
}
