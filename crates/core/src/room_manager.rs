//! Multi-room lifecycle and the shared datagram dispatcher.

use crate::addrs::LocalAddrs;
use crate::command::CoreCommand;
use crate::config::{RoomSpec, parse_cidr};
use crate::node_auth::NodeAuth;
use crate::protocol::{Member, Roster, ip_in_subnet, now_millis, room_id, room_key};
use crate::registry::{ConnectionRegistry, InboundDatagram};
use crate::relay::RelayPacket;
use crate::room::RoomCtx;
use crate::room_dataplane::{RoomHandle, ipv4_dst, ipv4_src};
use crate::room_pubsub::RoomPubSub;
use crate::status::StatusHandle;
use crate::tree::TreeState;
use anyhow::{Context, Result};
use saorsa_gossip::groups::GroupContext;
use saorsa_gossip::runtime::GossipRuntime;
use saorsa_gossip::types::TopicId;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use tokio::sync::{Mutex, mpsc};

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
    rooms: Mutex<Vec<RoomHandle>>,
    inbound_rx: Mutex<Option<mpsc::Receiver<InboundDatagram>>>,
}

impl RoomManager {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        gossip: Arc<GossipRuntime>,
        auth: Arc<NodeAuth>,
        local_addrs: Arc<RwLock<LocalAddrs>>,
        registry: Arc<ConnectionRegistry>,
        inbound_rx: mpsc::Receiver<InboundDatagram>,
        status: StatusHandle,
        node_name: String,
        gossip_secs: u64,
        has_known_peers: bool,
        known_peers: Vec<SocketAddr>,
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
            rooms: Mutex::new(Vec::new()),
            inbound_rx: Mutex::new(Some(inbound_rx)),
        })
    }

    pub async fn has_room(&self, name: &str) -> bool {
        self.rooms.lock().await.iter().any(|room| room.room == name)
    }

    pub async fn add_room(
        self: &Arc<Self>,
        spec: &RoomSpec,
        commands: Option<mpsc::UnboundedReceiver<CoreCommand>>,
        primary: bool,
    ) -> Result<()> {
        let room = room_id(&spec.room, &spec.password);
        let key = room_key(&spec.room, &spec.password)?;
        let (net, net_len) = parse_cidr(&spec.subnet)?;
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
        ));
        let mut rx = control.subscribe().await;
        let addrs = self
            .local_addrs
            .read()
            .map(|a| a.candidates())
            .unwrap_or_default();
        let preferred = crate::state::load_last_ip(&ctx.room, &self_peer.0);

        let (assigned, members) = if self.has_known_peers {
            control
                .join(&mut rx, spec.ip, preferred, &self.node_name, &addrs)
                .await
                .with_context(|| format!("join room {}", spec.room))?
        } else {
            (
                crate::room::choose_bootstrap_ip(spec.ip, preferred, ctx)
                    .with_context(|| format!("bootstrap IP for {}", spec.room))?,
                Vec::new(),
            )
        };
        crate::state::save_last_ip(&ctx.room, &self_peer.0, assigned);

        {
            let mut r = roster.lock().await;
            r.merge(&members);
            if r.get(&self_peer).is_none() {
                r.insert_local(Member {
                    peer: self_peer.0,
                    ip: assigned,
                    name: self.node_name.clone(),
                    addrs,
                    epoch: now_millis(),
                });
            }
        }
        for member in roster.lock().await.members() {
            self.registry
                .note_addrs(member.peer_id(), &member.addrs)
                .await;
        }

        let handle = crate::room_dataplane::start(
            spec,
            ctx,
            Arc::clone(&self.registry),
            Arc::clone(&roster),
            Arc::clone(&tree),
            assigned,
            Arc::clone(&self.status),
            primary,
            commands,
        )
        .await?;
        let control_task = control.spawn(rx);
        handle.tasks.lock().await.push(control_task);
        self.rooms.lock().await.push(handle);
        tracing::info!(room = %spec.room, %assigned, "room started");
        Ok(())
    }

    pub async fn attach_tun(&self, name: &str) -> Result<()> {
        let room = {
            let rooms = self.rooms.lock().await;
            rooms
                .iter()
                .find(|room| room.room == name)
                .cloned()
                .with_context(|| format!("room {name} not found"))?
        };
        room.attach_tun().await
    }

    pub async fn remove_room(&self, name: &str) -> bool {
        let handle = {
            let mut rooms = self.rooms.lock().await;
            let Some(index) = rooms.iter().position(|room| room.room == name) else {
                return false;
            };
            if rooms[index].primary {
                return false;
            }
            rooms.remove(index)
        };
        handle.abort_tasks().await;
        if let Ok(mut status) = self.status.write() {
            status.rooms.retain(|room| room.room != name);
        }
        true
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
                if let Some(relay) = RelayPacket::decode(&packet) {
                    manager.handle_relay(peer, relay).await;
                    continue;
                }
                let Some(dst) = ipv4_dst(&packet) else {
                    continue;
                };
                let Some(src) = ipv4_src(&packet) else {
                    continue;
                };
                let rooms = manager.rooms.lock().await.clone();
                let mut delivered = false;
                for room in rooms {
                    if !ip_in_subnet(dst, room.ctx.net, room.ctx.net_len) {
                        continue;
                    }
                    let member = room.roster.lock().await.get(&peer).cloned();
                    let Some(member) = member else {
                        tracing::debug!(%dst, %src, room = %room.room, "drop: peer not in room");
                        continue;
                    };
                    if member.ip != src {
                        tracing::warn!(%dst, %src, expected = %member.ip, room = %room.room, "drop: source IP mismatch");
                        continue;
                    }
                    if room.tun_tx.send(packet.clone()).await.is_err() {
                        tracing::warn!(room = %room.room, "room TUN closed");
                    } else {
                        tracing::debug!(%dst, %src, room = %room.room, "delivered to room TUN");
                    }
                    delivered = true;
                    break;
                }
                if !delivered {
                    tracing::debug!(%dst, %src, "drop: no room for destination");
                }
            }
        });
    }

    async fn handle_relay(&self, from: ant_quic::PeerId, relay: RelayPacket) {
        if relay.ttl == 0 {
            tracing::debug!(%from, "relay ttl exhausted");
            return;
        }
        let Some(src_ip) = ipv4_src(&relay.payload) else {
            return;
        };
        let rooms = self.rooms.lock().await.clone();
        for room in rooms {
            let (origin, immediate, target) = {
                let roster = room.roster.lock().await;
                (
                    roster.get(&ant_quic::PeerId(relay.src_peer)).cloned(),
                    roster.get(&from).cloned(),
                    roster.get(&ant_quic::PeerId(relay.dst_peer)).cloned(),
                )
            };
            let (Some(origin), Some(_immediate), Some(_target)) = (origin, immediate, target)
            else {
                continue;
            };
            if origin.ip != src_ip {
                tracing::warn!(%from, %src_ip, expected = %origin.ip, "relay origin IP mismatch");
                return;
            }
            if relay.dst_peer == room.ctx.self_peer.0 {
                if room.tun_tx.send(relay.payload.clone()).await.is_err() {
                    tracing::warn!(room = %room.room, "relay target TUN closed");
                } else {
                    tracing::debug!(room = %room.room, "relay delivered to TUN");
                }
                return;
            }
            let target_id = ant_quic::PeerId(relay.dst_peer);
            if self.registry.is_connected(&target_id).await {
                let addrs = room
                    .roster
                    .lock()
                    .await
                    .get(&target_id)
                    .map(|m| m.addrs.clone())
                    .unwrap_or_default();
                let forwarded = RelayPacket {
                    ttl: relay.ttl - 1,
                    ..relay
                };
                tracing::debug!(
                    room = %room.room,
                    target = %target_id.to_hex(),
                    ttl = forwarded.ttl,
                    "relay direct to target"
                );
                self.registry
                    .send_or_dial(target_id, &addrs, None, forwarded.encode())
                    .await;
                return;
            }
            let next = {
                let tree = room.tree.lock().await;
                let Some(next) = tree.route_next_hop(room.ctx.self_peer.0, relay.dst_peer) else {
                    tracing::debug!(
                        room = %room.room,
                        target = ?relay.dst_peer,
                        "relay has no next hop"
                    );
                    return;
                };
                next
            };
            if next == from.0 {
                tracing::warn!(%from, "relay loop detected");
                return;
            }
            let next_id = ant_quic::PeerId(next);
            let addrs = room
                .roster
                .lock()
                .await
                .get(&next_id)
                .map(|m| m.addrs.clone())
                .unwrap_or_default();
            let forwarded = RelayPacket {
                ttl: relay.ttl - 1,
                ..relay
            };
            tracing::debug!(room = %room.room, next = %next_id.to_hex(), ttl = forwarded.ttl, "forwarding relay");
            self.registry
                .send_or_dial(next_id, &addrs, None, forwarded.encode())
                .await;
            return;
        }
        tracing::debug!(%from, target = ?relay.dst_peer, "relay target not in any room");
    }
}
