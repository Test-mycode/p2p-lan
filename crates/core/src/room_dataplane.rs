//! Per-room TUN and outbound path over the shared ConnectionRegistry.

use crate::command::{CoreCommand, parse_peer_hex};
use crate::config::RoomSpec;
use crate::netcfg;
use crate::protocol::Roster;
use crate::registry::ConnectionRegistry;
use crate::relay::{DEFAULT_TTL, RelayPacket};
use crate::room::RoomCtx;
use crate::status::{MemberStatus, RoomStatus, StatusHandle};
use crate::tree::TreeState;
use anyhow::{Result, bail};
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
    pub tree: Arc<Mutex<TreeState>>,
    pub tun_tx: mpsc::Sender<Vec<u8>>,
    pub tasks: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    pub primary: bool,
    spec: RoomSpec,
    assigned: Ipv4Addr,
    plane: Arc<RoomDataPlane>,
    tun: Arc<Mutex<Option<Arc<Tun>>>>,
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
        let mut tun_rx = tun.spawn_reader()?;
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
        for task in self.tasks.lock().await.drain(..) {
            task.abort();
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
    local_ip: Ipv4Addr,
}

impl RoomDataPlane {
    async fn send_packet(self: &Arc<Self>, packet: Vec<u8>) {
        let Some(dst) = ipv4_dst(&packet) else {
            return;
        };
        if dst == self.local_ip {
            return;
        }
        let member = {
            let roster = self.roster.lock().await;
            roster
                .lookup_ip(dst)
                .and_then(|peer| roster.get(&peer).cloned())
        };
        let Some(member) = member else {
            tracing::debug!(%dst, room = %self.room, "no roster entry for destination; dropped");
            return;
        };
        let peer = member.peer_id();
        let coordinator_peer = {
            let tree = self.tree.lock().await;
            tree.parent.or(tree.root)
        };
        let coordinator = match coordinator_peer {
            Some(coord_peer) if coord_peer != peer.0 => {
                let coord_id = ant_quic::PeerId(coord_peer);
                if let Ok(Some(conn)) = self.registry.endpoint.get_quic_connection(&coord_id) {
                    Some(conn.remote_address())
                } else {
                    let roster = self.roster.lock().await;
                    roster.get(&coord_id).and_then(|m| m.addrs.first().copied())
                }
            }
            _ => None,
        };
        tracing::debug!(
            %dst,
            %peer,
            ?coordinator,
            bytes = packet.len(),
            "room outbound packet"
        );
        if std::env::var_os("P2P_FORCE_RELAY").is_none() {
            if self.registry.is_connected(&peer).await {
                self.registry
                    .send_or_dial(peer, &member.addrs, coordinator, packet)
                    .await;
                return;
            }
            // Relay-first: don't block the first packet on a QUIC hole
            // punch. Keep the target active so the registry keeps trying
            // direct while the relay carries current traffic.
            self.registry.mark_active(peer).await;
            self.registry
                .start_connect(peer, &member.addrs, coordinator)
                .await;
        }
        self.send_relay(peer.0, packet).await;
    }

    async fn send_relay(&self, dst_peer: [u8; 32], packet: Vec<u8>) {
        let self_peer = self.registry.endpoint.peer_id().0;
        let (parent, backups, target_root, tree_next, roots) = {
            let tree = self.tree.lock().await;
            let target_root = tree.root_for(dst_peer);
            let tree_next = tree.route_next_hop(self_peer, dst_peer);
            (
                tree.parent,
                tree.valid_backups(),
                target_root,
                tree_next,
                tree.roots(Instant::now()),
            )
        };
        let mut candidates = Vec::with_capacity(2 + roots.len() + backups.len());
        for root in roots {
            if root != self_peer && !candidates.contains(&root) {
                candidates.push(root);
            }
        }
        if let Some(parent) = parent {
            candidates.push(parent);
        }
        if let Some(next) = tree_next
            && next != self_peer
            && !candidates.contains(&next)
        {
            candidates.push(next);
        }
        for backup in backups {
            if !candidates.contains(&backup) {
                candidates.push(backup);
            }
        }
        if let Some(root) = target_root
            && root != self_peer
            && !candidates.contains(&root)
        {
            candidates.push(root);
        }
        let parent_is_target = parent == Some(dst_peer);
        let target_is_root = target_root == Some(dst_peer);
        // A root can accept a relay addressed to itself. A non-root target
        // must not be its own next hop; if the target is the parent, use the
        // alternate root instead of looping the relay back.
        candidates.retain(|peer| {
            *peer != dst_peer || tree_next == Some(*peer) || (target_is_root && !parent_is_target)
        });
        if candidates.is_empty() {
            tracing::debug!(dst = ?dst_peer, room = %self.room, "no tree parent or backup; relay dropped");
            return;
        }
        // Prefer the route for our own tree, then the target's root if it is
        // not our primary parent, then any connected candidate.
        let preferred = tree_next
            .filter(|next| *next != self_peer && candidates.contains(next))
            .or_else(|| {
                target_root.filter(|root| {
                    *root != self_peer && Some(*root) != parent && candidates.contains(root)
                })
            });
        let mut next = None;
        for peer in &candidates {
            if self.registry.is_connected(&ant_quic::PeerId(*peer)).await {
                next = Some(*peer);
                break;
            }
        }
        let next = next.or(preferred).unwrap_or(candidates[0]);
        let next_id = ant_quic::PeerId(next);
        let addrs = {
            let roster = self.roster.lock().await;
            roster
                .get(&next_id)
                .map(|m| m.addrs.clone())
                .unwrap_or_default()
        };
        let relay = RelayPacket {
            dst_peer,
            src_peer: self.registry.endpoint.peer_id().0,
            ttl: DEFAULT_TTL,
            payload: packet,
        };
        tracing::info!(
            room = %self.room,
            next = %next_id.to_hex(),
            "no direct path; relaying via tree"
        );
        self.registry
            .send_or_dial(next_id, &addrs, None, relay.encode())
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
    assigned: Ipv4Addr,
    status: StatusHandle,
    primary: bool,
    commands: Option<mpsc::UnboundedReceiver<CoreCommand>>,
) -> Result<RoomHandle> {
    let (tun_tx, mut tun_out_rx) = mpsc::channel::<Vec<u8>>(1024);
    let tasks = Arc::new(Mutex::new(Vec::new()));
    let tun_slot: Arc<Mutex<Option<Arc<Tun>>>> = Arc::new(Mutex::new(None));
    let plane = Arc::new(RoomDataPlane {
        room: spec.room.clone(),
        roster: Arc::clone(&roster),
        registry: Arc::clone(&registry),
        tree: Arc::clone(&tree),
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
        let task = tokio::spawn(async move {
            let mut ticks = 0u64;
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let methods = registry.conn_methods().await;
                let kept = registry.keep_peers().await;
                let members = roster.lock().await.members();
                let tree = tree_status.lock().await;
                let member_status: Vec<MemberStatus> = members
                    .iter()
                    .map(|m| {
                        let peer = m.peer_id();
                        let direct = methods.contains_key(&peer);
                        MemberStatus {
                            peer: peer.to_hex(),
                            name: m.name.clone(),
                            ip: m.ip.to_string(),
                            addrs: m.addrs.iter().map(|a| a.to_string()).collect(),
                            connected: direct,
                            relayed: !direct
                                && peer.0 != self_peer
                                && tree.route_next_hop(self_peer, peer.0).is_some(),
                            kept: kept.contains(&peer),
                            method: methods.get(&peer).cloned(),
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
                            .find(|r| r.room == room)
                            .map(|r| r.tree.clone())
                    })
                    .unwrap_or_default();
                let tun_attached = tun_slot.lock().await.is_some();
                let room_status = RoomStatus {
                    room: room.clone(),
                    assigned: Some(assigned),
                    tun_attached,
                    connections,
                    members: member_status.clone(),
                    tree,
                };
                if let Ok(mut s) = status.write() {
                    if let Some(existing) = s.rooms.iter_mut().find(|r| r.room == room) {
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
        tree,
        tun_tx,
        tasks,
        primary,
        spec: spec.clone(),
        assigned,
        plane: Arc::clone(&plane),
        tun: Arc::clone(&tun_slot),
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
