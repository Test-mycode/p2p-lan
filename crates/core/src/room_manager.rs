//! Multi-room lifecycle and the shared datagram dispatcher.

use crate::addrs::LocalAddrs;
use crate::app_relay;
use crate::command::CoreCommand;
use crate::config::{RoomSpec, parse_cidr, validate_room_spec};
use crate::node_auth::NodeAuth;
use crate::protocol::{Member, Roster, ip_in_subnet, now_millis, room_id, room_key};
use crate::registry::{ConnectionRegistry, InboundDatagram};
use crate::relay_pool::RelayDirectory;
use crate::room::RoomCtx;
use crate::room_dataplane::{RoomHandle, ipv4_dst, ipv4_src};
use crate::room_pubsub::RoomPubSub;
use crate::status::StatusHandle;
use crate::tree::TreeState;
use anyhow::{Context, Result};
use bytes::Bytes;
use saorsa_gossip::groups::GroupContext;
use saorsa_gossip::runtime::GossipRuntime;
use saorsa_gossip::types::TopicId;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use tokio::sync::{Mutex, mpsc, watch};

pub struct RoomManager {
    gossip: Arc<GossipRuntime>,
    auth: Arc<NodeAuth>,
    local_addrs: Arc<RwLock<LocalAddrs>>,
    registry: Arc<ConnectionRegistry>,
    status: StatusHandle,
    node_name: String,
    gossip_secs: u64,
    has_known_peers: bool,
    known_peers: Vec<SocketAddr>,
    shutdown: watch::Receiver<bool>,
    rooms: Mutex<Vec<Arc<RoomHandle>>>,
    inbound_rx: Mutex<Option<mpsc::Receiver<InboundDatagram>>>,
    relay_dir: Arc<Mutex<RelayDirectory>>,
    local_relay: Option<SocketAddr>,
    relay_candidates: Vec<SocketAddr>,
}

impl RoomManager {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        gossip: Arc<GossipRuntime>,
        auth: Arc<NodeAuth>,
        local_addrs: Arc<RwLock<LocalAddrs>>,
        registry: Arc<ConnectionRegistry>,
        inbound_rx: mpsc::Receiver<InboundDatagram>,
        relay_dir: Arc<Mutex<RelayDirectory>>,
        local_relay: Option<SocketAddr>,
        relay_candidates: Vec<SocketAddr>,
        status: StatusHandle,
        node_name: String,
        gossip_secs: u64,
        has_known_peers: bool,
        known_peers: Vec<SocketAddr>,
        shutdown: watch::Receiver<bool>,
    ) -> Arc<Self> {
        Arc::new(Self {
            gossip,
            auth,
            local_addrs,
            registry,
            status,
            node_name,
            gossip_secs,
            has_known_peers,
            known_peers,
            shutdown,
            rooms: Mutex::new(Vec::new()),
            inbound_rx: Mutex::new(Some(inbound_rx)),
            relay_dir,
            local_relay,
            relay_candidates,
        })
    }

    pub async fn add_room(
        self: &Arc<Self>,
        spec: &RoomSpec,
        commands: Option<mpsc::UnboundedReceiver<CoreCommand>>,
        primary: bool,
    ) -> Result<()> {
        validate_room_spec(spec)?;
        let room = room_id(&spec.room, &spec.password);
        let (net, net_len) = parse_cidr(&spec.subnet)?;
        {
            let rooms = self.rooms.lock().await;
            anyhow::ensure!(
                !rooms.iter().any(|existing| existing.ctx.room == room),
                "room already exists: {}",
                spec.room
            );
            for existing in rooms.iter() {
                let (existing_net, existing_len) = parse_cidr(&existing.spec.subnet)?;
                anyhow::ensure!(
                    (existing_net, existing_len) != (net, net_len),
                    "房间 subnet 重复: {}/{}/{}",
                    spec.room,
                    net,
                    net_len
                );
                if !spec.relay_only && !existing.spec.relay_only {
                    anyhow::ensure!(
                        existing.spec.tun_name != spec.tun_name,
                        "房间 TUN 名称重复: {}",
                        spec.tun_name
                    );
                }
            }
        }
        let key = room_key(&spec.room, &spec.password)?;
        let self_peer = ant_quic::PeerId(self.gossip.peer_id().to_bytes());
        let ctx = RoomCtx {
            room,
            key,
            self_peer,
            net,
            net_len,
        };
        let topic = TopicId::new(room);
        self.gossip
            .groups_by_topic
            .write()
            .await
            .insert(topic, GroupContext::new(topic));
        let roster = Arc::new(Mutex::new(Roster::new()));
        let max_children = spec.max_tree_children.clamp(1, 64) as usize;
        let tree = Arc::new(Mutex::new(if spec.tree_root {
            TreeState::new_root(self_peer.0, now_millis(), max_children)
        } else {
            TreeState::new(max_children)
        }));
        let control = Arc::new(RoomPubSub::new(
            Arc::clone(&self.gossip),
            topic,
            ctx,
            Arc::clone(&roster),
            Arc::clone(&self.registry),
            Arc::clone(&self.local_addrs),
            Arc::clone(&self.auth),
            Arc::clone(&self.status),
            spec.room.clone(),
            Arc::clone(&tree),
            self.gossip_secs,
            spec.observer_parents.clamp(0, 8) as usize,
            self.known_peers.clone(),
            Arc::clone(&self.relay_dir),
            self.local_relay,
            self.relay_candidates.clone(),
            self.shutdown.clone(),
        ));
        let mut rx = control.subscribe().await;
        let addrs = self
            .local_addrs
            .read()
            .map(|a| a.broadcast_candidates())
            .unwrap_or_default();
        let preferred = crate::state::load_last_ip(&ctx.room, &self_peer.0);

        let joined = if self.has_known_peers {
            control
                .join(&mut rx, spec.ip, preferred, &self.node_name, &addrs)
                .await
        } else {
            crate::room::choose_bootstrap_ip(spec.ip, preferred, ctx)
                .map(|ip| (ip, Vec::new()))
        };
        let (assigned, members) = match joined {
            Ok(value) => value,
            Err(err) => {
                self.gossip.groups_by_topic.write().await.remove(&topic);
                return Err(err).with_context(|| format!("join room {}", spec.room));
            }
        };
        crate::state::save_last_ip(&ctx.room, &self_peer.0, assigned);

        {
            let mut r = roster.lock().await;
            r.merge_except(&members, self_peer.0);
            // The local assignment is authoritative: a stale remote roster
            // entry must not leave this node with an IP its TUN does not own.
            r.insert_local(Member {
                peer: self_peer.0,
                ip: assigned,
                name: self.node_name.clone(),
                addrs,
                epoch: now_millis(),
            });
        }
        let members = {
            let roster = roster.lock().await;
            roster.members()
        };
        for member in members {
            self.registry
                .note_addrs(member.peer_id(), &member.addrs)
                .await;
        }

        let handle = match crate::room_dataplane::start(
            spec,
            ctx,
            Arc::clone(&self.registry),
            Arc::clone(&roster),
            Arc::clone(&tree),
            Arc::clone(&self.relay_dir),
            Arc::clone(&control),
            assigned,
            Arc::clone(&self.status),
            primary,
            commands,
        )
        .await
        {
            Ok(handle) => handle,
            Err(err) => {
                self.gossip.groups_by_topic.write().await.remove(&topic);
                return Err(err);
            }
        };
        let control_task = control.spawn(rx);
        handle.tasks.lock().await.push(control_task);
        self.rooms.lock().await.push(Arc::new(handle));
        tracing::info!(room = %spec.room, %assigned, "room started");
        Ok(())
    }

    pub async fn attach_tun(&self, room_id: [u8; 32]) -> Result<()> {
        let room = {
            let rooms = self.rooms.lock().await;
            rooms
                .iter()
                .find(|room| room.ctx.room == room_id)
                .cloned()
                .with_context(|| format!("room {} not found", crate::protocol::room_hex(&room_id)))?
        };
        room.attach_tun().await
    }

    pub async fn remove_room(&self, room_id: [u8; 32]) -> bool {
        let handle = {
            let mut rooms = self.rooms.lock().await;
            let Some(index) = rooms.iter().position(|room| room.ctx.room == room_id) else {
                return false;
            };
            if rooms[index].primary {
                return false;
            }
            rooms.remove(index)
        };
        let room_id = handle.ctx.room;
        let route = parse_cidr(&handle.spec.subnet).ok();
        let route_iface = handle.spec.tun_name.clone();
        let route_enabled = !handle.spec.relay_only;
        handle.control.leave().await;
        handle.abort_tasks().await;
        if route_enabled
            && let Some((net, len)) = route
        {
            if let Err(err) = crate::netcfg::remove_route(&route_iface, net, len) {
                tracing::debug!(room = %crate::protocol::room_hex(&room_id), %err, "room route removal skipped");
            }
        }
        self.gossip.groups_by_topic.write().await.remove(&TopicId::new(room_id));
        if let Ok(mut status) = self.status.write() {
            status.rooms.retain(|room| room.room_id != crate::protocol::room_hex(&room_id));
        }
        true
    }

    async fn handle_app_relay(
        &self,
        peer: ant_quic::PeerId,
        tag: app_relay::RoomTag,
        payload: Bytes,
    ) {
        let Some(src) = ipv4_src(&payload) else {
            return;
        };
        let Some(dst) = ipv4_dst(&payload) else {
            return;
        };
        let room = {
            let rooms = self.rooms.lock().await;
            rooms
                .iter()
                .find(|room| {
                    room.room_tag() == tag && ip_in_subnet(dst, room.ctx.net, room.ctx.net_len)
                })
                .cloned()
        };
        let Some(room) = room else {
            tracing::debug!(%src, %dst, "app relay: no room for envelope");
            return;
        };
        let source_peer = room
            .roster
            .lock()
            .await
            .lookup_ip_addrs(src)
            .map(|(peer, _)| peer);
        let Some(source_peer) = source_peer else {
            tracing::debug!(%src, %dst, room = %room.room, "app relay: source not in room");
            return;
        };
        let sender_is_source = source_peer == peer;
        if !sender_is_source && !room.is_relay_peer(peer).await {
            tracing::debug!(
                %src,
                %dst,
                room = %room.room,
                sender = %peer.to_hex(),
                "app relay: untrusted source envelope"
            );
            return;
        }
        if dst == room.local_ip() {
            if room.tun_tx.send(payload).await.is_err() {
                tracing::warn!(room = %room.room, "app relay: room TUN closed");
            } else {
                tracing::debug!(%src, %dst, room = %room.room, "app relay: delivered to TUN");
            }
            return;
        }
        let target = room
            .roster
            .lock()
            .await
            .lookup_ip_addrs(dst)
            .map(|(peer, _)| peer);
        let Some(target) = target else {
            tracing::debug!(%dst, room = %room.room, "app relay: target not in room");
            return;
        };
        if target == peer {
            tracing::debug!(%dst, room = %room.room, "app relay: refusing loop");
            return;
        }
        let envelope = app_relay::encode(tag, &payload);
        if room.forward_relay(target, envelope).await {
            tracing::debug!(%src, %dst, room = %room.room, target = %target.to_hex(), "app relay: forwarded");
        } else {
            tracing::debug!(%src, %dst, room = %room.room, target = %target.to_hex(), "app relay: target not directly connected");
        }
    }

    pub fn spawn_dispatcher(self: &Arc<Self>) {
        let Some(mut rx) = self
            .inbound_rx
            .try_lock()
            .ok()
            .and_then(|mut slot| slot.take())
        else {
            tracing::warn!("room dispatcher already started");
            return;
        };
        let manager = Arc::clone(self);
        tokio::spawn(async move {
            while let Some(InboundDatagram { peer, packet }) = rx.recv().await {
                if let Some((tag, payload)) = app_relay::decode(&packet) {
                    manager.handle_app_relay(peer, tag, payload).await;
                    continue;
                }
                let Some(dst) = ipv4_dst(&packet) else {
                    continue;
                };
                let Some(src) = ipv4_src(&packet) else {
                    continue;
                };
                let target = {
                    let rooms = manager.rooms.lock().await;
                    let mut target = None;
                    for room in rooms.iter() {
                        if !ip_in_subnet(dst, room.ctx.net, room.ctx.net_len) {
                            continue;
                        }
                        let Some(member_ip) = room.roster.lock().await.ip_for(&peer) else {
                            tracing::debug!(%dst, %src, room = %room.room, "drop: peer not in room");
                            continue;
                        };
                        if member_ip != src {
                            tracing::warn!(%dst, %src, expected = %member_ip, room = %room.room, "drop: source IP mismatch");
                            continue;
                        }
                        target = Some(Arc::clone(room));
                        break;
                    }
                    target
                };
                let Some(room) = target else {
                    tracing::debug!(%dst, %src, "drop: no room for destination");
                    continue;
                };
                if room.tun_tx.send(packet).await.is_err() {
                    tracing::warn!(room = %room.room, "room TUN closed");
                } else {
                    tracing::debug!(%dst, %src, room = %room.room, "delivered to room TUN");
                }
            }
        });
    }

}
