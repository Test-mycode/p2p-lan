//! Room control plane over saorsa-gossip PubSub (Plumtree/HyParView).
//!
//! The room topic is the room hash. Join/auth/roster/heartbeat/tombstone
//! messages keep the existing MAC/password/IPAM semantics; delivery is done by
//! the gossip stack instead of direct `P2pEndpoint::send`.

use crate::addrs::{LocalAddrs, dedupe_addrs};
use crate::node_auth::NodeAuth;
use crate::protocol::{
    ControlMsg, MEMBER_TTL, Member, Roster, TOMBSTONE_TTL, auto_candidate, decode_sealed,
    encode_sealed, heartbeat_mac, is_reserved, join_req_mac, join_resp_mac, now_millis, roster_mac,
    relay_advert_mac, relay_candidates_mac, tombstone_mac, validate_ip,
};
use crate::relay_pool::RelayDirectory;
use crate::registry::ConnectionRegistry;
use crate::room::RoomCtx;
use crate::status::{Phase, StatusHandle, TreeStatus, clear_error, set_error, set_phase};
use crate::tree::{MAX_ADVERT_HOPS, TreeState, has_promotion_quorum};
use anyhow::{Context, Result, bail};
use bytes::Bytes;
use rand::Rng;
use saorsa_gossip::runtime::GossipRuntime;
use saorsa_gossip::types::{PeerId as GossipPeerId, TopicId};
use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, mpsc, watch};

const PARENT_PROBE_AFTER: Duration = Duration::from_secs(4);
const PARENT_PROBE_TIMEOUT: Duration = Duration::from_secs(4);

pub(crate) struct RoomPubSub {
    runtime: Arc<GossipRuntime>,
    topic: TopicId,
    ctx: RoomCtx,
    roster: Arc<Mutex<Roster>>,
    registry: Arc<ConnectionRegistry>,
    local_addrs: Arc<RwLock<LocalAddrs>>,
    auth: Arc<NodeAuth>,
    auth_warn: Mutex<HashMap<[u8; 32], Instant>>,
    status: StatusHandle,
    room_name: String,
    tree: Arc<Mutex<TreeState>>,
    gossip_secs: u64,
    observer_parents: usize,
    known_peers: Vec<SocketAddr>,
    relay_dir: Arc<Mutex<RelayDirectory>>,
    local_relay: Option<SocketAddr>,
    relay_candidates: Vec<SocketAddr>,
    shutdown: watch::Receiver<bool>,
}

impl RoomPubSub {
    pub(crate) fn new(
        runtime: Arc<GossipRuntime>,
        topic: TopicId,
        ctx: RoomCtx,
        roster: Arc<Mutex<Roster>>,
        registry: Arc<ConnectionRegistry>,
        local_addrs: Arc<RwLock<LocalAddrs>>,
        auth: Arc<NodeAuth>,
        status: StatusHandle,
        room_name: String,
        tree: Arc<Mutex<TreeState>>,
        gossip_secs: u64,
        observer_parents: usize,
        known_peers: Vec<SocketAddr>,
        relay_dir: Arc<Mutex<RelayDirectory>>,
        local_relay: Option<SocketAddr>,
        relay_candidates: Vec<SocketAddr>,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        Self {
            runtime,
            topic,
            ctx,
            roster,
            registry,
            local_addrs,
            auth,
            auth_warn: Mutex::new(HashMap::new()),
            status,
            room_name,
            tree,
            gossip_secs,
            observer_parents,
            known_peers,
            relay_dir,
            local_relay,
            relay_candidates,
            shutdown,
        }
    }

    pub(crate) async fn leave(&self) {
        let peer = self.ctx.self_peer.0;
        let epoch = now_millis();
        let mac = crate::protocol::tombstone_mac(&self.ctx.key, &self.ctx.room, &peer, epoch);
        let _ = self
            .publish_control(&ControlMsg::Tombstone {
                room: self.ctx.room,
                peer,
                removed_epoch: epoch,
                mac,
            })
            .await;
        let parent = self.tree.lock().await.parent.unwrap_or(peer);
        let _ = self
            .publish_control(&ControlMsg::TreeLeave {
                room: self.ctx.room,
                peer,
                parent,
                mac: [0u8; 32],
            })
            .await;
    }

    pub(crate) async fn subscribe(&self) -> mpsc::UnboundedReceiver<(GossipPeerId, Bytes)> {
        self.runtime.subscribe_ready(self.topic).await
    }

    async fn publish_raw(&self, data: Vec<u8>) -> Result<()> {
        let pubsub = self.runtime.pubsub.read().await;
        pubsub
            .publish(self.topic, Bytes::from(data))
            .await
            .context("pubsub publish")
    }

    async fn publish_control(&self, msg: &ControlMsg) -> Result<()> {
        let mut msg = msg.clone();
        if msg.tree_mac_value().is_some() {
            msg.seal_tree(&self.ctx.key);
        }
        self.publish_raw(encode_sealed(&self.ctx.key, &self.ctx.room, &msg))
            .await
    }

    async fn admitted_active_peers(&self) -> Vec<GossipPeerId> {
        self.runtime
            .membership
            .read()
            .await
            .active_view()
            .into_iter()
            .filter(|peer| self.auth.is_admitted(peer))
            .collect()
    }

    async fn refresh_topic_peers(&self) {
        let peers = self.admitted_active_peers().await;
        self.runtime
            .pubsub
            .write()
            .await
            .set_topic_peers(self.topic, peers)
            .await;
    }

    /// Wait until HyParView has at least one admitted active peer and publish
    /// it into the PubSub topic state.
    async fn wait_for_seed(&self) -> Result<()> {
        for _ in 0..300 {
            if *self.shutdown.borrow() {
                bail!("shutdown requested while waiting for room seed");
            }
            self.refresh_topic_peers().await;
            if !self.admitted_active_peers().await.is_empty() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if self.auth.enabled() {
            bail!("no admitted gossip peer (node auth failed or peer unreachable)")
        } else {
            bail!("no active gossip peer (known peer unreachable)")
        }
    }

    /// Publish JoinReq and wait for a matching JoinResp.
    pub(crate) async fn join(
        &self,
        rx: &mut mpsc::UnboundedReceiver<(GossipPeerId, Bytes)>,
        fixed: Option<Ipv4Addr>,
        preferred: Option<Ipv4Addr>,
        name: &str,
        addrs: &[SocketAddr],
    ) -> Result<(Ipv4Addr, Vec<Member>)> {
        let mut attempt = 0u32;
        let mut shutdown = self.shutdown.clone();
        let join_deadline = Instant::now() + Duration::from_secs(30);
        let mut preferred = preferred.filter(|ip| {
            validate_ip(*ip, self.ctx.net, self.ctx.net_len).is_ok()
                && !is_reserved(*ip, self.ctx.net, self.ctx.net_len)
        });
        let mut rejected_preferred = None;
        let mut addrs = addrs.to_vec();
        dedupe_addrs(&mut addrs);

        loop {
            if Instant::now() >= join_deadline {
                bail!("join room timed out after 30s");
            }
            if attempt >= 100 {
                bail!("no free automatic IP after 100 attempts");
            }
            let candidate = match fixed {
                Some(ip) => {
                    validate_ip(ip, self.ctx.net, self.ctx.net_len)?;
                    ip
                }
                None => {
                    if let Some(ip) = preferred.take() {
                        ip
                    } else {
                        let mut chosen = None;
                        while chosen.is_none() {
                            if attempt >= 100 {
                                bail!("no free automatic IP after 100 attempts");
                            }
                            let ip = auto_candidate(
                                self.ctx.net,
                                self.ctx.net_len,
                                &self.ctx.key,
                                &self.ctx.self_peer.0,
                                attempt,
                            );
                            attempt += 1;
                            if is_reserved(ip, self.ctx.net, self.ctx.net_len)
                                || rejected_preferred == Some(ip)
                            {
                                continue;
                            }
                            chosen = Some(ip);
                        }
                        chosen.expect("auto candidate")
                    }
                }
            };

            self.wait_for_seed().await?;
            let mut nonce = [0u8; 16];
            rand::rng().fill_bytes(&mut nonce);
            let mac = join_req_mac(
                &self.ctx.key,
                &self.ctx.room,
                &self.ctx.self_peer.0,
                &candidate,
                name,
                &addrs,
                &nonce,
            );
            self.publish_control(&ControlMsg::JoinReq {
                room: self.ctx.room,
                peer: self.ctx.self_peer.0,
                ip: candidate,
                name: name.to_owned(),
                addrs: addrs.clone(),
                nonce,
                mac,
            })
            .await?;
            tracing::info!(%candidate, "pubsub join request sent");

            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                    break;
                };
                let received = tokio::select! {
                    _ = shutdown.changed() => bail!("shutdown requested while joining room"),
                    result = tokio::time::timeout(remaining, rx.recv()) => result,
                };
                let (from, data) = match received {
                    Ok(Some(v)) => v,
                    Ok(None) => bail!("pubsub subscription closed"),
                    Err(_) => break,
                };
                if from.to_bytes() == self.ctx.self_peer.0 {
                    continue;
                }
                if !self.auth.is_admitted(&from) {
                    continue;
                }
                let Some(msg) = decode_sealed(&self.ctx.key, &self.ctx.room, &data) else {
                    continue;
                };
                match msg {
                    ControlMsg::JoinResp {
                        room,
                        nonce: resp_nonce,
                        accepted,
                        reason,
                        roster: members,
                        mac,
                    } => {
                        if room != self.ctx.room || resp_nonce != nonce {
                            continue;
                        }
                        let expected = join_resp_mac(
                            &self.ctx.key,
                            &self.ctx.room,
                            &nonce,
                            accepted,
                            &reason,
                            &members,
                        );
                        if expected != mac {
                            bail!("JoinResp bad MAC");
                        }
                        if accepted {
                            let changed = self.roster.lock().await.merge_except(&members, self.ctx.self_peer.0);
                            crate::state::save_last_ip(
                                &self.ctx.room,
                                &self.ctx.self_peer.0,
                                candidate,
                            );
                            tracing::info!(peer = %from, changed, "pubsub joined room");
                            set_phase(&self.status, Phase::Online);
                            clear_error(&self.status);
                            return Ok((candidate, members));
                        }
                        tracing::warn!(%candidate, reason, "pubsub IP claim rejected");
                        if fixed.is_some() {
                            bail!("fixed IP {candidate} conflict: {reason}");
                        }
                        rejected_preferred = Some(candidate);
                        break;
                    }
                    other => {
                        self.handle_msg(from, other).await?;
                    }
                }
            }
            if fixed.is_some() {
                bail!("fixed IP {candidate} no JoinResp");
            }
        }
    }

    /// Spawn the long-lived room control loop on the pubsub receiver.
    pub(crate) fn spawn(
        self: Arc<Self>,
        mut rx: mpsc::UnboundedReceiver<(GossipPeerId, Bytes)>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(self.gossip_secs.max(1)));
            loop {
                tokio::select! {
                    msg = rx.recv() => {
                        let Some((from, data)) = msg else { break };
                        if from.to_bytes() == self.ctx.self_peer.0 {
                            continue;
                        }
                        let Some(msg) = decode_sealed(&self.ctx.key, &self.ctx.room, &data) else {
                    continue;
                };
                        if let Err(err) = self.handle_msg(from, msg).await {
                            tracing::warn!(%err, "pubsub room message failed");
                        }
                    }
                    _ = tick.tick() => {
                        if let Err(err) = self.tick().await {
                            tracing::warn!(%err, "pubsub room tick failed");
                        }
                    }
                }
            }
        })
    }

    async fn tick(&self) -> Result<()> {
        self.refresh_topic_peers().await;
        self.relay_dir.lock().await.prune(MEMBER_TTL, Instant::now());
        let epoch = now_millis();
        let local_candidates = self
            .local_addrs
            .read()
            .map(|a| a.broadcast_candidates())
            .unwrap_or_default();
        let (self_member, members, version, expired, addrs_changed) = {
            let mut r = self.roster.lock().await;
            r.refresh_self(self.ctx.self_peer.0, epoch);
            let addrs_changed = r.update_self_addrs(self.ctx.self_peer.0, local_candidates, epoch);
            let expired = r.expire(self.ctx.self_peer.0, MEMBER_TTL);
            r.expire_tombstones(TOMBSTONE_TTL);
            (
                r.get(&self.ctx.self_peer).cloned(),
                r.members(),
                r.version,
                expired,
                addrs_changed,
            )
        };
        if addrs_changed {
            tracing::info!("self member address hints refreshed");
        }
        if let Some(member) = self_member {
            let mac = heartbeat_mac(&self.ctx.key, &self.ctx.room, &member);
            self.publish_control(&ControlMsg::Heartbeat {
                room: self.ctx.room,
                member,
                mac,
            })
            .await?;
        }
        if let Some(endpoint) = self.local_relay {
            let epoch = now_millis();
            let mac = relay_advert_mac(
                &self.ctx.key,
                &self.ctx.room,
                &self.ctx.self_peer.0,
                &endpoint,
                epoch,
            );
            self.publish_control(&ControlMsg::RelayAdvert {
                room: self.ctx.room,
                peer: self.ctx.self_peer.0,
                endpoint,
                epoch,
                mac,
            })
            .await?;
        }
        let mut endpoints = self.relay_candidates.clone();
        if let Some(endpoint) = self.local_relay {
            endpoints.push(endpoint);
        }
        if !endpoints.is_empty() {
            let endpoints = endpoints;
            let mac = relay_candidates_mac(&self.ctx.key, &self.ctx.room, &self.ctx.self_peer.0, &endpoints);
            self.publish_control(&ControlMsg::RelayCandidates {
                room: self.ctx.room,
                peer: self.ctx.self_peer.0,
                endpoints,
                mac,
            })
            .await?;
        }
        self.publish_control(&ControlMsg::Roster {
            room: self.ctx.room,
            from: self.ctx.self_peer.0,
            version,
            mac: roster_mac(
                &self.ctx.key,
                &self.ctx.room,
                &self.ctx.self_peer.0,
                version,
                &members,
            ),
            members,
        })
        .await?;
        for peer in expired {
            let removed_epoch = now_millis();
            self.publish_control(&ControlMsg::Tombstone {
                room: self.ctx.room,
                peer,
                removed_epoch,
                mac: tombstone_mac(&self.ctx.key, &self.ctx.room, &peer, removed_epoch),
            })
            .await?;
        }
        self.keep_known_members().await;
        self.tree_tick().await?;
        Ok(())
    }

    async fn keep_known_members(&self) {
        if self.known_peers.is_empty() {
            return;
        }
        let kept = self.registry.keep_peers().await;
        let members = self.roster.lock().await.members();
        for member in members {
            let peer = ant_quic::PeerId(member.peer);
            if peer == self.ctx.self_peer || kept.contains(&peer) {
                continue;
            }
            if member
                .addrs
                .iter()
                .any(|addr| self.known_peers.contains(addr))
            {
                tracing::info!(room = %self.room_name, peer = %peer.to_hex(), "keeping configured known peer");
                self.registry.keep_peer(peer, &member.addrs).await;
            }
        }
    }

    async fn tree_tick(&self) -> Result<()> {
        let now = Instant::now();
        let self_peer = self.ctx.self_peer.0;
        let mut adverts = Vec::new();
        let mut forwarded = Vec::new();
        let mut heartbeats = Vec::new();
        let mut backups = Vec::new();
        let promote;
        let mut join = None;
        let mut ping = None;
        let mut status = {
            let mut tree = self.tree.lock().await;
            tree.expire_children(now);
            tree.prune_adverts(now);
            if tree.parent_expired(now) {
                tracing::warn!(room = %self.room_name, "tree parent lease expired; reparenting");
                tree.clear_parent(now);
            }
            if let Some(parent) = tree.ping_expired(now, PARENT_PROBE_TIMEOUT) {
                tracing::warn!(
                    room = %self.room_name,
                    parent = %GossipPeerId::new(parent),
                    "tree parent probe timeout; reparenting"
                );
                tree.probe_timeouts = tree.probe_timeouts.saturating_add(1);
                tree.clear_parent(now);
            }
            if tree.should_probe_parent(now, PARENT_PROBE_AFTER)
                && let Some(parent) = tree.parent
            {
                let mut nonce = [0u8; 16];
                rand::rng().fill_bytes(&mut nonce);
                tree.record_ping(parent, nonce, now);
                ping = Some((parent, nonce));
            }
            if tree.root.is_none() && tree.parent.is_none() {
                tree.mark_rootless(now);
            } else {
                tree.clear_rootless();
            }
            promote = tree.should_promote_root(now) && tree.roots(now).is_empty();
            if let Some((root, epoch, depth, path)) = tree.advert() {
                adverts.push(ControlMsg::TreeAdvert {
                    room: self.ctx.room,
                    peer: self_peer,
                    root,
                    root_epoch: epoch,
                    depth,
                    path: path.clone(),
                    children: tree.children.len() as u32,
                    max_children: tree.max_children as u32,
                    hops: 0,
                    mac: [0u8; 32],
                });
                if let Some(parent) = tree.parent {
                    heartbeats.push(ControlMsg::TreeHeartbeat {
                        room: self.ctx.room,
                        peer: self_peer,
                        parent,
                        root,
                        root_epoch: epoch,
                        depth,
                        path,
                        children: tree.children.len() as u32,
                        max_children: tree.max_children as u32,
                        mac: [0u8; 32],
                    });
                }
            }
            for (peer, root, epoch, depth, path, children, max_children, hops) in
                tree.forwardable_adverts(MAX_ADVERT_HOPS, now)
            {
                if peer == self_peer {
                    continue;
                }
                forwarded.push(ControlMsg::TreeAdvert {
                    room: self.ctx.room,
                    peer,
                    root,
                    root_epoch: epoch,
                    depth,
                    path,
                    children,
                    max_children,
                    hops: hops.saturating_add(1),
                    mac: [0u8; 32],
                });
            }
            if self.observer_parents > 0 {
                backups =
                    tree.select_backup_parents(&self_peer, tree.parent, self.observer_parents, now);
            } else {
                backups.clear();
            }
            tree.backups = backups.clone();
            if !tree.is_root(&self_peer)
                && tree.parent.is_none()
                && tree.should_send_join(now)
                && let Some(parent) = tree.select_parent(&self_peer, now)
                && let Some((root, epoch)) = tree.offer_for(parent)
            {
                let mut nonce = [0u8; 16];
                rand::rng().fill_bytes(&mut nonce);
                tree.record_join(parent, nonce, now);
                join = Some((parent, root, epoch, nonce));
            }
            tree_status(&tree)
        };
        if promote {
            let members = self.roster.lock().await.members();
            let total = members.len();
            let mut connected = 1;
            let mut lower_connected = false;
            for member in members {
                if member.peer == self_peer {
                    continue;
                }
                if self
                    .registry
                    .is_connected(&ant_quic::PeerId(member.peer))
                    .await
                {
                    connected += 1;
                    if member.peer < self_peer {
                        lower_connected = true;
                    }
                }
            }
            if !lower_connected && has_promotion_quorum(total, connected) {
                let mut tree = self.tree.lock().await;
                if tree.promote_root(self_peer, now_millis()) {
                    tracing::warn!(
                        room = %self.room_name,
                        "rootless forest: promoting self to root"
                    );
                    status = tree_status(&tree);
                }
            } else if !lower_connected {
                tracing::debug!(
                    room = %self.room_name,
                    total,
                    connected,
                    "root promotion waiting for quorum"
                );
            }
        }
        for advert in adverts {
            self.publish_control(&advert).await?;
        }
        for advert in forwarded {
            self.publish_control(&advert).await?;
        }
        for heartbeat in heartbeats {
            self.publish_control(&heartbeat).await?;
        }
        if let Some((parent, nonce)) = ping {
            self.publish_control(&ControlMsg::TreePing {
                room: self.ctx.room,
                peer: self_peer,
                parent,
                nonce,
                mac: [0u8; 32],
            })
            .await?;
        }
        if let Some((parent, root, epoch, nonce)) = join {
            self.publish_control(&ControlMsg::TreeJoinReq {
                room: self.ctx.room,
                peer: self_peer,
                parent,
                root,
                root_epoch: epoch,
                nonce,
                mac: [0u8; 32],
            })
            .await?;
        }
        self.update_tree_status(status);
        Ok(())
    }

    fn update_tree_status(&self, tree: TreeStatus) {
        let Ok(mut status) = self.status.write() else {
            return;
        };
        let room_id = crate::protocol::room_hex(&self.ctx.room);
        if let Some(room) = status.rooms.iter_mut().find(|r| r.room_id == room_id) {
            room.tree = tree;
        } else {
            status.rooms.push(crate::status::RoomStatus {
                room: self.room_name.clone(),
                room_id,
                assigned: None,
                tun_attached: false,
                connections: 0,
                members: Vec::new(),
                tree,
            });
        }
    }

    async fn handle_msg(&self, from: GossipPeerId, msg: ControlMsg) -> Result<()> {
        let from_bytes = from.to_bytes();
        if !self.auth.is_admitted(&from) {
            let now = Instant::now();
            let should_warn = {
                let mut warned = self.auth_warn.lock().await;
                match warned.get(&from_bytes) {
                    Some(last) if now.duration_since(*last) < Duration::from_secs(60) => false,
                    _ => {
                        warned.insert(from_bytes, now);
                        true
                    }
                }
            };
            if should_warn {
                tracing::warn!(%from, "room message rejected before node auth");
            } else {
                tracing::debug!(%from, "room message rejected before node auth");
            }
            return Ok(());
        }
        if msg.tree_mac_value().is_some() {
            let expected = msg.tree_mac(&self.ctx.key);
            if expected != msg.tree_mac_value() {
                tracing::warn!(%from, "tree control bad MAC");
                return Ok(());
            }
        }
        match msg {
            ControlMsg::JoinReq {
                room,
                peer,
                ip,
                name,
                mut addrs,
                nonce,
                mac,
            } => {
                if room != self.ctx.room {
                    tracing::warn!(%from, "JoinReq room mismatch");
                    return Ok(());
                }
                let expected = join_req_mac(
                    &self.ctx.key,
                    &self.ctx.room,
                    &peer,
                    &ip,
                    &name,
                    &addrs,
                    &nonce,
                );
                if expected != mac {
                    tracing::warn!(%from, "JoinReq bad MAC");
                    return Ok(());
                }

                let expired = {
                    let mut r = self.roster.lock().await;
                    r.clear_tombstone(peer);
                    r.expire(self.ctx.self_peer.0, MEMBER_TTL)
                };
                for peer in expired {
                    let removed_epoch = now_millis();
                    self.publish_control(&ControlMsg::Tombstone {
                        room: self.ctx.room,
                        peer,
                        removed_epoch,
                        mac: tombstone_mac(&self.ctx.key, &self.ctx.room, &peer, removed_epoch),
                    })
                    .await?;
                }

                let mut reject = None;
                if let Err(err) = validate_ip(ip, self.ctx.net, self.ctx.net_len) {
                    reject = Some(err.to_string());
                } else if let Some(owner) = self.roster.lock().await.owner_of(ip) {
                    if owner.0 != peer {
                        reject = Some(format!("IP {ip} already owned by {}", owner.to_hex()));
                    }
                }

                self.refresh_topic_peers().await;
                if let Some(reason) = reject {
                    tracing::warn!(%from, %ip, reason, "pubsub join rejected");
                    let members = self.roster.lock().await.members();
                    let mac = join_resp_mac(
                        &self.ctx.key,
                        &self.ctx.room,
                        &nonce,
                        false,
                        &reason,
                        &members,
                    );
                    self.publish_control(&ControlMsg::JoinResp {
                        room: self.ctx.room,
                        nonce,
                        accepted: false,
                        reason,
                        mac,
                        roster: members,
                    })
                    .await?;
                    return Ok(());
                }

                dedupe_addrs(&mut addrs);
                let member = Member {
                    peer,
                    ip,
                    name: name.chars().take(64).collect(),
                    addrs,
                    epoch: now_millis(),
                };
                let changed = {
                    let mut r = self.roster.lock().await;
                    let changed = r.merge(&[member]);
                    r.touch(peer);
                    changed
                };
                let members_len = self.roster.lock().await.len();
                tracing::info!(%from, %ip, changed, members = members_len, "pubsub join accepted");
                let members = self.roster.lock().await.members();
                self.publish_control(&ControlMsg::JoinResp {
                    room: self.ctx.room,
                    nonce,
                    accepted: true,
                    reason: String::new(),
                    mac: join_resp_mac(&self.ctx.key, &self.ctx.room, &nonce, true, "", &members),
                    roster: members,
                })
                .await?;
                Ok(())
            }
            ControlMsg::JoinResp {
                room,
                nonce,
                accepted,
                reason,
                roster,
                mac,
            } => {
                if room != self.ctx.room {
                    return Ok(());
                }
                let expected = join_resp_mac(
                    &self.ctx.key,
                    &self.ctx.room,
                    &nonce,
                    accepted,
                    &reason,
                    &roster,
                );
                if expected != mac {
                    tracing::warn!(%from, "JoinResp bad MAC");
                    return Ok(());
                }
                if accepted {
                    let changed = self.roster.lock().await.merge_except(&roster, self.ctx.self_peer.0);
                    tracing::info!(%from, changed, "pubsub roster merged from JoinResp");
                    set_phase(&self.status, Phase::Online);
                    clear_error(&self.status);
                } else if self.roster.lock().await.get(&self.ctx.self_peer).is_none() {
                    set_error(&self.status, reason);
                }
                Ok(())
            }
            ControlMsg::Roster {
                room,
                from: from_field,
                version,
                members,
                mac,
            } => {
                if room != self.ctx.room {
                    tracing::warn!(%from, "Roster room mismatch");
                    return Ok(());
                }
                let expected = roster_mac(
                    &self.ctx.key,
                    &self.ctx.room,
                    &from_field,
                    version,
                    &members,
                );
                if expected != mac {
                    tracing::warn!(%from, "Roster bad MAC");
                    return Ok(());
                }
                let changed = self.roster.lock().await.merge_except(&members, self.ctx.self_peer.0);
                if changed {
                    tracing::info!(%from, version, members = members.len(), "pubsub roster updated");
                }
                Ok(())
            }
            ControlMsg::RelayCandidates {
                room,
                peer,
                endpoints,
                mac,
            } => {
                if room != self.ctx.room {
                    return Ok(());
                }
                if relay_candidates_mac(&self.ctx.key, &self.ctx.room, &peer, &endpoints) != mac {
                    tracing::warn!(%from, "RelayCandidates bad MAC");
                    return Ok(());
                }
                let endpoints: Vec<_> = endpoints
                    .into_iter()
                    .filter(|endpoint| {
                        endpoint.port() != 0
                            && !endpoint.ip().is_unspecified()
                            && !endpoint.ip().is_loopback()
                            && !endpoint.ip().is_multicast()
                    })
                    .take(32)
                    .collect();
                self.relay_dir
                    .lock()
                    .await
                    .record_candidates(peer, endpoints, Instant::now());
                Ok(())
            }
            ControlMsg::RelayAdvert {
                room,
                peer,
                endpoint,
                epoch,
                mac,
            } => {
                if room != self.ctx.room {
                    return Ok(());
                }
                if relay_advert_mac(&self.ctx.key, &self.ctx.room, &peer, &endpoint, epoch) != mac {
                    tracing::warn!(%from, "RelayAdvert bad MAC");
                    return Ok(());
                }
                // A stable external endpoint is a hard requirement. Never
                // accept unspecified, loopback, multicast, or private
                // observed addresses as a public meeting relay.
                let ip = endpoint.ip();
                if endpoint.port() == 0
                    || ip.is_unspecified()
                    || ip.is_loopback()
                    || ip.is_multicast()
                {
                    tracing::warn!(%from, %endpoint, "RelayAdvert unusable endpoint");
                    return Ok(());
                }
                self.relay_dir
                    .lock()
                    .await
                    .record(peer, endpoint, Instant::now());
                tracing::debug!(%from, %endpoint, "relay capability advertised");
                Ok(())
            }
            ControlMsg::Heartbeat { room, member, mac } => {
                if room != self.ctx.room {
                    return Ok(());
                }
                if heartbeat_mac(&self.ctx.key, &self.ctx.room, &member) != mac {
                    tracing::warn!(%from, "Heartbeat bad MAC");
                    return Ok(());
                }
                let changed = {
                    let mut r = self.roster.lock().await;
                    r.clear_tombstone(member.peer);
                    let changed = r.merge(std::slice::from_ref(&member));
                    r.touch(member.peer);
                    changed
                };
                if changed {
                    tracing::info!(%from, ip = %member.ip, "pubsub heartbeat refreshed");
                }
                Ok(())
            }
            ControlMsg::Tombstone {
                room,
                peer,
                removed_epoch,
                mac,
            } => {
                if room != self.ctx.room {
                    return Ok(());
                }
                if tombstone_mac(&self.ctx.key, &self.ctx.room, &peer, removed_epoch) != mac {
                    tracing::warn!(%from, "Tombstone bad MAC");
                    return Ok(());
                }
                if peer == self.ctx.self_peer.0 {
                    return Ok(());
                }
                self.roster.lock().await.tombstone(peer, Instant::now());
                tracing::info!(%from, removed = %GossipPeerId::new(peer), "pubsub tombstoned");
                Ok(())
            }
            ControlMsg::TreeAdvert {
                room,
                peer,
                root,
                root_epoch,
                depth,
                path,
                children,
                max_children,
                hops,
                ..
            } => {
                // Root/parents re-publish direct-child adverts one hop so
                // nodes that cannot reach a child directly can still use it
                // as a parent candidate. Tree messages carry a room-key MAC
                // and may arrive through any PubSub neighbour.
                if room != self.ctx.room || peer == self.ctx.self_peer.0 {
                    return Ok(());
                }
                if peer != from_bytes {
                    tracing::debug!(%from, forwarded = %GossipPeerId::new(peer), "tree advert forwarded");
                }
                let now = Instant::now();
                let mut tree = self.tree.lock().await;
                if !tree.observe_advert_hops(
                    peer,
                    root,
                    root_epoch,
                    depth,
                    path,
                    children,
                    max_children,
                    hops,
                    now,
                ) {
                    tracing::warn!(%from, "invalid tree advert path");
                    return Ok(());
                }
                if peer == from_bytes && tree.parent == Some(peer) {
                    tree.mark_parent_seen(peer, now);
                }
                let status = tree_status(&tree);
                drop(tree);
                self.update_tree_status(status);
                Ok(())
            }
            ControlMsg::TreeJoinReq {
                room,
                peer,
                parent,
                root,
                root_epoch,
                nonce,
                ..
            } => {
                if room != self.ctx.room
                    || parent != self.ctx.self_peer.0
                    || peer == self.ctx.self_peer.0
                {
                    return Ok(());
                }
                let mut tree = self.tree.lock().await;
                let (accepted, reason, depth, path) = if tree.root != Some(root)
                    || tree.root_epoch != root_epoch
                    || tree.path.is_empty()
                    || tree.path.contains(&peer)
                    || (!tree.can_accept_child() && !tree.children.contains_key(&peer))
                {
                    (
                        false,
                        "parent has no matching root path or child capacity".to_owned(),
                        0,
                        Vec::new(),
                    )
                } else {
                    let now = Instant::now();
                    tree.touch_child(peer, now);
                    let mut path = tree.path.clone();
                    path.push(peer);
                    (true, String::new(), tree.depth + 1, path)
                };
                let status = tree_status(&tree);
                drop(tree);
                self.publish_control(&ControlMsg::TreeJoinResp {
                    room: self.ctx.room,
                    parent: self.ctx.self_peer.0,
                    child: peer,
                    root,
                    root_epoch,
                    depth,
                    path,
                    nonce,
                    accepted,
                    reason,
                    mac: [0u8; 32],
                })
                .await?;
                self.update_tree_status(status);
                Ok(())
            }
            ControlMsg::TreeJoinResp {
                room,
                parent,
                child,
                root,
                root_epoch,
                depth,
                path,
                nonce,
                accepted,
                reason,
                ..
            } => {
                if room != self.ctx.room || child != self.ctx.self_peer.0 {
                    return Ok(());
                }
                let mut tree = self.tree.lock().await;
                if tree.pending_nonce(parent) != Some(nonce) {
                    return Ok(());
                }
                let now = Instant::now();
                if accepted {
                    if !tree.accept(
                        parent,
                        root,
                        root_epoch,
                        depth,
                        path,
                        self.ctx.self_peer.0,
                        now,
                    ) {
                        tracing::warn!(%from, "tree join response has invalid path");
                        tree.clear_pending();
                    } else {
                        tracing::info!(%from, depth, "tree parent accepted");
                    }
                } else {
                    tree.clear_pending();
                    tracing::warn!(%from, %reason, "tree join rejected");
                }
                let status = tree_status(&tree);
                drop(tree);
                self.update_tree_status(status);
                Ok(())
            }
            ControlMsg::TreeHeartbeat {
                room,
                peer,
                parent,
                root,
                root_epoch,
                depth,
                path,
                children,
                max_children,
                ..
            } => {
                if room != self.ctx.room {
                    return Ok(());
                }
                let mut tree = self.tree.lock().await;
                let now = Instant::now();
                if parent == self.ctx.self_peer.0 {
                    tree.touch_child(peer, now);
                } else if tree.parent == Some(peer) {
                    let _ = tree.observe_advert_hops(
                        peer,
                        root,
                        root_epoch,
                        depth,
                        path,
                        children,
                        max_children,
                        0,
                        now,
                    );
                    tree.mark_parent_seen(peer, now);
                }
                let status = tree_status(&tree);
                drop(tree);
                self.update_tree_status(status);
                Ok(())
            }
            ControlMsg::TreePing {
                room,
                peer,
                parent,
                nonce,
                ..
            } => {
                if room != self.ctx.room
                    || parent != self.ctx.self_peer.0
                    || peer == self.ctx.self_peer.0
                {
                    return Ok(());
                }
                self.publish_control(&ControlMsg::TreePong {
                    room: self.ctx.room,
                    parent: self.ctx.self_peer.0,
                    child: peer,
                    nonce,
                    mac: [0u8; 32],
                })
                .await?;
                Ok(())
            }
            ControlMsg::TreePong {
                room,
                parent,
                child,
                nonce,
                ..
            } => {
                if room != self.ctx.room || child != self.ctx.self_peer.0 {
                    return Ok(());
                }
                let now = Instant::now();
                let mut tree = self.tree.lock().await;
                let accepted = tree.accept_pong(parent, nonce, now);
                let status = tree_status(&tree);
                drop(tree);
                if accepted {
                    self.update_tree_status(status);
                }
                Ok(())
            }
            ControlMsg::TreeLeave {
                room,
                peer,
                parent,
                ..
            } => {
                if room != self.ctx.room {
                    return Ok(());
                }
                let mut tree = self.tree.lock().await;
                if parent == self.ctx.self_peer.0 {
                    tree.remove_child(peer);
                }
                if tree.parent == Some(peer) {
                    tree.clear_parent(Instant::now());
                }
                let status = tree_status(&tree);
                drop(tree);
                self.update_tree_status(status);
                Ok(())
            }
        }
    }
}

fn tree_peer_hex(peer: [u8; 32]) -> String {
    ant_quic::PeerId(peer).to_hex()
}

fn tree_status(tree: &TreeState) -> TreeStatus {
    TreeStatus {
        root: tree.root.map(tree_peer_hex),
        root_epoch: tree.root_epoch,
        parent: tree.parent.map(tree_peer_hex),
        depth: tree.depth,
        path: tree.path.iter().copied().map(tree_peer_hex).collect(),
        children: tree
            .children_sorted()
            .into_iter()
            .map(tree_peer_hex)
            .collect(),
        max_children: tree.max_children as u32,
        backups: tree
            .valid_backups()
            .into_iter()
            .map(tree_peer_hex)
            .collect(),
        known_adverts: tree
            .known_adverts()
            .into_iter()
            .map(tree_peer_hex)
            .collect(),
        roots: tree
            .roots(Instant::now())
            .into_iter()
            .map(tree_peer_hex)
            .collect(),
        reparents: tree.reparents,
        probe_timeouts: tree.probe_timeouts,
        promotions: tree.promotions,
    }
}
