//! Room protocol: join/auth, roster gossip, and IP -> peer lookup.

use ant_quic::PeerId;
use argon2::Argon2;
use saorsa_pqc::symmetric::{ChaCha20Poly1305Cipher, SymmetricKey};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const MAGIC: &[u8; 8] = b"P2PLAN01";
pub const VERSION: u8 = 1;

/// A member must refresh its epoch (heartbeat or gossip carrying a newer epoch)
/// within this window, otherwise it is expired.
/// WAN links can lose several heartbeats; 60s caused avoidable tombstone
/// churn on high-latency peers. Keep this above the gossip/heartbeat cadence.
pub const MEMBER_TTL: Duration = Duration::from_secs(180);
/// How long a deleted peer ID is kept as a tombstone.
pub const TOMBSTONE_TTL: Duration = Duration::from_secs(600);

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Member {
    pub peer: [u8; 32],
    pub ip: Ipv4Addr,
    /// Human-readable node name; display only.
    #[serde(default)]
    pub name: String,
    /// Stable underlay addresses broadcast to the room. Never path-observed
    /// NAT endpoints; those are only valid for the peer that observed them.
    pub addrs: Vec<SocketAddr>,
    /// Join/update epoch in milliseconds. Higher wins during roster merge.
    pub epoch: u64,
}

impl Member {
    pub fn peer_id(&self) -> PeerId {
        PeerId(self.peer)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ControlMsg {
    JoinReq {
        room: [u8; 32],
        peer: [u8; 32],
        ip: Ipv4Addr,
        #[serde(default)]
        name: String,
        addrs: Vec<SocketAddr>,
        nonce: [u8; 16],
        mac: [u8; 32],
    },
    JoinResp {
        room: [u8; 32],
        nonce: [u8; 16],
        accepted: bool,
        reason: String,
        roster: Vec<Member>,
        mac: [u8; 32],
    },
    Roster {
        room: [u8; 32],
        from: [u8; 32],
        version: u64,
        members: Vec<Member>,
        mac: [u8; 32],
    },
    /// Liveness refresh from the member itself.
    Heartbeat {
        room: [u8; 32],
        member: Member,
        mac: [u8; 32],
    },
    /// Explicit relay capability with a stable external endpoint.
    RelayAdvert {
        room: [u8; 32],
        peer: [u8; 32],
        endpoint: SocketAddr,
        epoch: u64,
        mac: [u8; 32],
    },
    /// Candidate relay endpoints known by this member. Only the union is
    /// used for selection; no client-side load estimate is inferred.
    RelayCandidates {
        room: [u8; 32],
        peer: [u8; 32],
        endpoints: Vec<SocketAddr>,
        mac: [u8; 32],
    },
    /// Removed member; receivers must not re-add it from stale gossip.
    Tombstone {
        room: [u8; 32],
        peer: [u8; 32],
        removed_epoch: u64,
        mac: [u8; 32],
    },
    /// M3 control-tree advert. `path` is root..self.
    TreeAdvert {
        room: [u8; 32],
        peer: [u8; 32],
        root: [u8; 32],
        root_epoch: u64,
        depth: u32,
        path: Vec<[u8; 32]>,
        #[serde(default)]
        children: u32,
        #[serde(default = "default_tree_children")]
        max_children: u32,
        #[serde(default)]
        hops: u8,
        #[serde(default)]
        mac: [u8; 32],
    },
    TreeJoinReq {
        room: [u8; 32],
        peer: [u8; 32],
        parent: [u8; 32],
        root: [u8; 32],
        root_epoch: u64,
        nonce: [u8; 16],
        #[serde(default)]
        mac: [u8; 32],
    },
    TreeJoinResp {
        room: [u8; 32],
        parent: [u8; 32],
        child: [u8; 32],
        root: [u8; 32],
        root_epoch: u64,
        depth: u32,
        path: Vec<[u8; 32]>,
        nonce: [u8; 16],
        accepted: bool,
        reason: String,
        #[serde(default)]
        mac: [u8; 32],
    },
    TreeHeartbeat {
        room: [u8; 32],
        peer: [u8; 32],
        parent: [u8; 32],
        root: [u8; 32],
        root_epoch: u64,
        depth: u32,
        path: Vec<[u8; 32]>,
        #[serde(default)]
        children: u32,
        #[serde(default = "default_tree_children")]
        max_children: u32,
        #[serde(default)]
        mac: [u8; 32],
    },
    TreePing {
        room: [u8; 32],
        peer: [u8; 32],
        parent: [u8; 32],
        nonce: [u8; 16],
        #[serde(default)]
        mac: [u8; 32],
    },
    TreePong {
        room: [u8; 32],
        parent: [u8; 32],
        child: [u8; 32],
        nonce: [u8; 16],
        #[serde(default)]
        mac: [u8; 32],
    },
    TreeLeave {
        room: [u8; 32],
        peer: [u8; 32],
        parent: [u8; 32],
        #[serde(default)]
        mac: [u8; 32],
    },
}

impl ControlMsg {
    fn tree_mac_slot(&mut self) -> Option<&mut [u8; 32]> {
        match self {
            ControlMsg::TreeAdvert { mac, .. }
            | ControlMsg::TreeJoinReq { mac, .. }
            | ControlMsg::TreeJoinResp { mac, .. }
            | ControlMsg::TreeHeartbeat { mac, .. }
            | ControlMsg::TreePing { mac, .. }
            | ControlMsg::TreePong { mac, .. }
            | ControlMsg::TreeLeave { mac, .. } => Some(mac),
            _ => None,
        }
    }

    /// Integrity tag for tree control. It binds every field except the tag
    /// itself, and is recomputed by forwarders after they adjust `hops`.
    pub fn tree_mac(&self, key: &[u8; 32]) -> Option<[u8; 32]> {
        let mut msg = self.clone();
        *msg.tree_mac_slot()? = [0u8; 32];
        let body = serde_json::to_vec(&msg).ok()?;
        Some(mac(key, &[b"tree-control-v1", &body]))
    }

    pub fn tree_mac_value(&self) -> Option<[u8; 32]> {
        match self {
            ControlMsg::TreeAdvert { mac, .. }
            | ControlMsg::TreeJoinReq { mac, .. }
            | ControlMsg::TreeJoinResp { mac, .. }
            | ControlMsg::TreeHeartbeat { mac, .. }
            | ControlMsg::TreePing { mac, .. }
            | ControlMsg::TreePong { mac, .. }
            | ControlMsg::TreeLeave { mac, .. } => Some(*mac),
            _ => None,
        }
    }

    pub fn seal_tree(&mut self, key: &[u8; 32]) -> bool {
        let Some(tag) = self.tree_mac(key) else {
            return false;
        };
        *self.tree_mac_slot().expect("tree mac slot") = tag;
        true
    }
}

fn default_tree_children() -> u32 {
    8
}

pub fn encode(msg: &ControlMsg) -> Vec<u8> {
    let mut out = Vec::with_capacity(256);
    out.extend_from_slice(MAGIC);
    out.push(VERSION);
    out.extend_from_slice(&serde_json::to_vec(msg).expect("control message serialization"));
    out
}

pub fn decode(bytes: &[u8]) -> Option<ControlMsg> {
    if bytes.len() <= MAGIC.len() + 1 || &bytes[..MAGIC.len()] != MAGIC {
        return None;
    }
    if bytes[MAGIC.len()] != VERSION {
        return None;
    }
    serde_json::from_slice(&bytes[MAGIC.len() + 1..]).ok()
}

const SEAL_MAGIC: &[u8; 8] = b"P2PSEAL1";
const SEAL_VERSION: u8 = 1;

/// Encrypt a control message with the room key. The room id is AAD, so a
/// sealed message cannot be replayed into another room even with a key leak.
pub fn encode_sealed(key: &[u8; 32], room: &[u8; 32], msg: &ControlMsg) -> Vec<u8> {
    let plaintext = encode(msg);
    let cipher = ChaCha20Poly1305Cipher::new(&SymmetricKey::from_bytes(*key));
    let (ciphertext, nonce) = cipher
        .encrypt(&plaintext, Some(room))
        .expect("room control encryption");
    let mut out = Vec::with_capacity(SEAL_MAGIC.len() + 1 + nonce.len() + ciphertext.len());
    out.extend_from_slice(SEAL_MAGIC);
    out.push(SEAL_VERSION);
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&ciphertext);
    out
}

pub fn decode_sealed(key: &[u8; 32], room: &[u8; 32], bytes: &[u8]) -> Option<ControlMsg> {
    let header = SEAL_MAGIC.len() + 1 + 12;
    if bytes.len() <= header || &bytes[..SEAL_MAGIC.len()] != SEAL_MAGIC {
        return None;
    }
    if bytes[SEAL_MAGIC.len()] != SEAL_VERSION {
        return None;
    }
    let nonce: [u8; 12] = bytes[SEAL_MAGIC.len() + 1..header].try_into().ok()?;
    let cipher = ChaCha20Poly1305Cipher::new(&SymmetricKey::from_bytes(*key));
    let plaintext = cipher.decrypt(&bytes[header..], &nonce, Some(room)).ok()?;
    decode(&plaintext)
}

/// Room identity is bound to both the room name and its password. Two rooms
/// with the same name but different passwords therefore have different
/// PubSub topics and cannot observe each other's gossip traffic.
pub fn room_id(room: &str, password: &str) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"p2p-lan-room-v2\0");
    hasher.update(&(room.len() as u64).to_le_bytes());
    hasher.update(room.as_bytes());
    hasher.update(&(password.len() as u64).to_le_bytes());
    hasher.update(password.as_bytes());
    *hasher.finalize().as_bytes()
}

/// Password KDF. Argon2id default parameters (64 MiB, t=3).
pub fn room_key(room: &str, password: &str) -> anyhow::Result<[u8; 32]> {
    let salt = room_id(room, password);
    let mut key = [0u8; 32];
    Argon2::default()
        .hash_password_into(password.as_bytes(), &salt[..16], &mut key)
        .map_err(|e| anyhow::anyhow!("argon2: {e}"))?;
    Ok(key)
}

pub fn mac(key: &[u8; 32], parts: &[&[u8]]) -> [u8; 32] {
    let mut h = blake3::Hasher::new_keyed(key);
    for part in parts {
        h.update(part);
    }
    *h.finalize().as_bytes()
}

pub fn join_req_mac(
    key: &[u8; 32],
    room: &[u8; 32],
    peer: &[u8; 32],
    ip: &Ipv4Addr,
    name: &str,
    addrs: &[SocketAddr],
    nonce: &[u8; 16],
) -> [u8; 32] {
    let body = serde_json::to_vec(&(room, peer, ip, name, addrs, nonce)).expect("join req");
    mac(key, &[b"join-req", &body])
}

pub fn join_resp_mac(
    key: &[u8; 32],
    room: &[u8; 32],
    nonce: &[u8; 16],
    accepted: bool,
    reason: &str,
    roster: &[Member],
) -> [u8; 32] {
    let body = serde_json::to_vec(&(room, nonce, accepted, reason, roster)).expect("join resp");
    mac(key, &[b"join-resp", &body])
}

pub fn roster_mac(
    key: &[u8; 32],
    room: &[u8; 32],
    from: &[u8; 32],
    version: u64,
    members: &[Member],
) -> [u8; 32] {
    let body = serde_json::to_vec(&(room, from, version, members)).expect("roster");
    mac(key, &[b"roster", &body])
}

pub fn relay_candidates_mac(
    key: &[u8; 32],
    room: &[u8; 32],
    peer: &[u8; 32],
    endpoints: &[SocketAddr],
) -> [u8; 32] {
    let body = serde_json::to_vec(&(room, peer, endpoints)).expect("relay candidates");
    mac(key, &[b"relay-candidates", &body])
}

pub fn relay_advert_mac(
    key: &[u8; 32],
    room: &[u8; 32],
    peer: &[u8; 32],
    endpoint: &SocketAddr,
    epoch: u64,
) -> [u8; 32] {
    let body = serde_json::to_vec(&(room, peer, endpoint, epoch)).expect("relay advert");
    mac(key, &[b"relay-advert", &body])
}

pub fn heartbeat_mac(key: &[u8; 32], room: &[u8; 32], member: &Member) -> [u8; 32] {
    let body = serde_json::to_vec(&(room, member)).expect("heartbeat");
    mac(key, &[b"heartbeat", &body])
}

pub fn tombstone_mac(
    key: &[u8; 32],
    room: &[u8; 32],
    peer: &[u8; 32],
    removed_epoch: u64,
) -> [u8; 32] {
    let body = serde_json::to_vec(&(room, peer, removed_epoch)).expect("tombstone");
    mac(key, &[b"tombstone", &body])
}

pub fn room_hex(bytes: &[u8; 32]) -> String {
    let mut out = String::with_capacity(64);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

pub fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Deterministic auto-IP candidate. For /24 uses 100..199 to keep the
/// conventional 2..99 range free for fixed addresses.
pub fn auto_candidate(
    net: Ipv4Addr,
    len: u8,
    key: &[u8; 32],
    peer: &[u8; 32],
    attempt: u32,
) -> Ipv4Addr {
    let mut h = blake3::Hasher::new_keyed(key);
    h.update(peer);
    h.update(&attempt.to_be_bytes());
    let digest = h.finalize();
    let b = digest.as_bytes();
    if len == 24 {
        let o = net.octets();
        Ipv4Addr::new(o[0], o[1], o[2], 100 + (b[0] % 100))
    } else {
        let host_bits = 32u32.saturating_sub(len as u32);
        let Some(size) = 1u32.checked_shl(host_bits) else {
            return net;
        };
        if size <= 2 {
            return net;
        }
        let host = (u32::from_be_bytes([b[0], b[1], b[2], b[3]]) % (size - 2)) + 1;
        Ipv4Addr::from(u32::from(net) | host)
    }
}

pub fn ip_in_subnet(ip: Ipv4Addr, net: Ipv4Addr, len: u8) -> bool {
    if len == 0 {
        return true;
    }
    let mask = u32::MAX << (32 - len as u32);
    (u32::from(ip) & mask) == (u32::from(net) & mask)
}

pub fn is_reserved(ip: Ipv4Addr, net: Ipv4Addr, len: u8) -> bool {
    if len >= 31 {
        return false;
    }
    let mask = u32::MAX << (32 - len as u32);
    let base = u32::from(net) & mask;
    let broadcast = base | !mask;
    let ip = u32::from(ip);
    ip == base || ip == broadcast
}

pub fn validate_ip(ip: Ipv4Addr, net: Ipv4Addr, len: u8) -> anyhow::Result<()> {
    anyhow::ensure!(
        ip_in_subnet(ip, net, len),
        "IP {ip} is outside room subnet {net}/{len}"
    );
    anyhow::ensure!(
        !is_reserved(ip, net, len),
        "IP {ip} is the network/broadcast address of {net}/{len}"
    );
    Ok(())
}

/// Room-wide membership state. Roster updates are LWW by `(epoch, peer)`.
/// Liveness is tracked locally: a member is expired if no newer epoch or
/// direct control message was observed within `MEMBER_TTL`.
#[derive(Debug, Default)]
pub struct Roster {
    members: HashMap<[u8; 32], Member>,
    seen: HashMap<[u8; 32], Instant>,
    tombstones: HashMap<[u8; 32], Instant>,
    pub version: u64,
}

impl Roster {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert_local(&mut self, member: Member) -> bool {
        self.version = self.version.saturating_add(1);
        self.seen.insert(member.peer, Instant::now());
        self.members.insert(member.peer, member).is_none()
    }

    pub fn merge_except(&mut self, incoming: &[Member], exclude: [u8; 32]) -> bool {
        let filtered: Vec<Member> = incoming
            .iter()
            .filter(|member| member.peer != exclude)
            .cloned()
            .collect();
        self.merge(&filtered)
    }

    pub fn merge(&mut self, incoming: &[Member]) -> bool {
        let mut changed = false;
        for m in incoming {
            if self.tombstones.contains_key(&m.peer) {
                continue;
            }
            match self.members.get(&m.peer) {
                Some(old) if old.epoch > m.epoch => {}
                Some(old) if old.epoch == m.epoch && old == m => {}
                _ => {
                    let newer = self
                        .members
                        .get(&m.peer)
                        .map_or(true, |old| m.epoch > old.epoch);
                    self.members.insert(m.peer, m.clone());
                    if newer {
                        self.seen.insert(m.peer, Instant::now());
                    }
                    changed = true;
                }
            }
        }
        if changed {
            self.version = self.version.saturating_add(1);
        }
        changed
    }

    /// Mark a peer as alive because we received a direct message from it.
    pub fn touch(&mut self, peer: [u8; 32]) {
        self.seen.insert(peer, Instant::now());
    }

    /// Refresh this node's own member epoch; called on every gossip tick.
    pub fn refresh_self(&mut self, peer: [u8; 32], epoch: u64) -> bool {
        self.seen.insert(peer, Instant::now());
        if let Some(member) = self.members.get_mut(&peer) {
            member.epoch = epoch.max(member.epoch.saturating_add(1));
            self.version = self.version.saturating_add(1);
            true
        } else {
            false
        }
    }

    /// Replace this node's own address hints without touching IP ownership.
    /// Returns true only when the address set actually changed.
    pub fn update_self_addrs(
        &mut self,
        peer: [u8; 32],
        mut addrs: Vec<SocketAddr>,
        epoch: u64,
    ) -> bool {
        let Some(member) = self.members.get_mut(&peer) else {
            return false;
        };
        crate::addrs::dedupe_addrs(&mut addrs);
        if member.addrs == addrs {
            return false;
        }
        member.addrs = addrs;
        member.epoch = epoch.max(member.epoch.saturating_add(1));
        self.seen.insert(peer, Instant::now());
        self.version = self.version.saturating_add(1);
        true
    }

    /// Remove members whose last freshness observation is older than `ttl`.
    /// Returns the removed peer IDs so the caller can broadcast tombstones.
    pub fn expire(&mut self, self_peer: [u8; 32], ttl: Duration) -> Vec<[u8; 32]> {
        let now = Instant::now();
        let victims: Vec<[u8; 32]> = self
            .seen
            .iter()
            .filter(|(peer, seen)| {
                **peer != self_peer
                    && self.members.contains_key(*peer)
                    && now.duration_since(**seen) > ttl
            })
            .map(|(peer, _)| *peer)
            .collect();
        for peer in &victims {
            self.members.remove(peer);
            self.seen.remove(peer);
            self.tombstones.insert(*peer, now);
            self.version = self.version.saturating_add(1);
        }
        victims
    }

    /// Add a tombstone and remove the member immediately.
    pub fn tombstone(&mut self, peer: [u8; 32], now: Instant) {
        let removed = self.members.remove(&peer).is_some();
        self.seen.remove(&peer);
        self.tombstones.insert(peer, now);
        if removed {
            self.version = self.version.saturating_add(1);
        }
    }

    /// A direct heartbeat/join from a previously expired peer revives it.
    pub fn clear_tombstone(&mut self, peer: [u8; 32]) -> bool {
        self.tombstones.remove(&peer).is_some()
    }

    pub fn expire_tombstones(&mut self, ttl: Duration) {
        let now = Instant::now();
        self.tombstones
            .retain(|_, seen| now.duration_since(*seen) <= ttl);
    }

    /// Deterministic IP owner: lowest PeerId wins if a conflict slipped through.
    pub fn owner_of(&self, ip: Ipv4Addr) -> Option<PeerId> {
        self.members
            .values()
            .filter(|m| m.ip == ip)
            .min_by_key(|m| m.peer)
            .map(|m| m.peer_id())
    }

    pub fn get(&self, peer: &PeerId) -> Option<&Member> {
        self.members.get(&peer.0)
    }

    pub fn ip_for(&self, peer: &PeerId) -> Option<Ipv4Addr> {
        self.members.get(&peer.0).map(|m| m.ip)
    }

    pub fn lookup_ip_addrs(&self, ip: Ipv4Addr) -> Option<(PeerId, Vec<SocketAddr>)> {
        let peer = self.owner_of(ip)?;
        let member = self.members.get(&peer.0)?;
        Some((peer, member.addrs.clone()))
    }

    pub fn members(&self) -> Vec<Member> {
        let mut out: Vec<Member> = self.members.values().cloned().collect();
        out.sort_by_key(|m| m.peer);
        out
    }

    pub fn len(&self) -> usize {
        self.members.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn member(peer: u8, ip: u8, epoch: u64) -> Member {
        Member {
            peer: [peer; 32],
            ip: Ipv4Addr::new(10, 42, 0, ip),
            name: format!("node-{peer}"),
            addrs: Vec::new(),
            epoch,
        }
    }

    #[test]
    fn expiry_removes_member_and_blocks_stale_gossip() {
        let self_peer = [9u8; 32];
        let mut roster = Roster::new();
        roster.insert_local(member(9, 2, 1));
        roster.merge(&[member(7, 7, 1)]);
        assert!(roster.get(&PeerId([7u8; 32])).is_some());

        std::thread::sleep(Duration::from_millis(5));
        let expired = roster.expire(self_peer, Duration::from_millis(1));
        assert_eq!(expired, vec![[7u8; 32]]);
        assert!(roster.get(&PeerId([7u8; 32])).is_none());
        assert!(roster.get(&PeerId(self_peer)).is_some());

        // A stale roster from another peer must not resurrect the tombstoned member.
        assert!(!roster.merge(&[member(7, 7, 2)]));
        assert!(roster.get(&PeerId([7u8; 32])).is_none());

        // A direct heartbeat/join clears the tombstone and revives it.
        assert!(roster.clear_tombstone([7u8; 32]));
        assert!(roster.merge(&[member(7, 7, 3)]));
        assert!(roster.get(&PeerId([7u8; 32])).is_some());
    }

    #[test]
    fn newer_epoch_refreshes_lease() {
        let mut roster = Roster::new();
        roster.merge(&[member(4, 4, 1)]);
        std::thread::sleep(Duration::from_millis(3));
        roster.merge(&[member(4, 4, 2)]);
        let expired = roster.expire([9u8; 32], Duration::from_millis(10));
        assert!(expired.is_empty());
    }

    #[test]
    fn self_address_update_keeps_priority_and_avoids_noop_epoch() {
        let peer = [9u8; 32];
        let mut roster = Roster::new();
        roster.insert_local(member(9, 2, 1));
        let observed: SocketAddr = "114.86.137.31:51234".parse().unwrap();
        let advertise: SocketAddr = "114.86.137.31:9000".parse().unwrap();
        assert!(roster.update_self_addrs(peer, vec![observed, advertise], 10));
        let epoch = roster.get(&PeerId(peer)).unwrap().epoch;
        assert!(!roster.update_self_addrs(peer, vec![observed, advertise], 11));
        assert_eq!(roster.get(&PeerId(peer)).unwrap().epoch, epoch);
        assert_eq!(
            roster.get(&PeerId(peer)).unwrap().addrs,
            vec![observed, advertise]
        );
    }

    #[test]
    fn room_identity_binds_room_name_and_password() {
        assert_ne!(room_id("room", "password-a"), room_id("room", "password-b"));
        assert_ne!(room_id("room-a", "password"), room_id("room-b", "password"));
        assert_eq!(room_id("room", "password"), room_id("room", "password"));
    }

    #[test]
    fn tree_control_mac_binds_forwarded_fields() {
        let key = [7u8; 32];
        let mut advert = ControlMsg::TreeAdvert {
            room: [9u8; 32],
            peer: [1u8; 32],
            root: [2u8; 32],
            root_epoch: 3,
            depth: 1,
            path: vec![[2u8; 32], [1u8; 32]],
            children: 2,
            max_children: 8,
            hops: 0,
            mac: [0u8; 32],
        };
        assert!(advert.seal_tree(&key));
        assert_eq!(advert.tree_mac_value(), advert.tree_mac(&key));

        let mut forwarded = advert.clone();
        if let ControlMsg::TreeAdvert { hops, .. } = &mut forwarded {
            *hops = 1;
        }
        assert_ne!(forwarded.tree_mac(&key), advert.tree_mac(&key));

        let mut tampered = advert.clone();
        if let ControlMsg::TreeAdvert { root, .. } = &mut tampered {
            *root = [3u8; 32];
        }
        assert_ne!(tampered.tree_mac(&key), advert.tree_mac(&key));
    }

    #[test]
    fn sealed_control_binds_room_and_rejects_tampering() {
        let key = [7u8; 32];
        let room = [9u8; 32];
        let other_room = [10u8; 32];
        let msg = ControlMsg::Tombstone {
            room,
            peer: [3u8; 32],
            removed_epoch: 11,
            mac: [4u8; 32],
        };
        let sealed = encode_sealed(&key, &room, &msg);
        assert!(matches!(
            decode_sealed(&key, &room, &sealed),
            Some(ControlMsg::Tombstone { .. })
        ));
        assert!(decode_sealed(&key, &other_room, &sealed).is_none());
        let mut tampered = sealed;
        let last = tampered.len() - 1;
        tampered[last] ^= 0x80;
        assert!(decode_sealed(&key, &room, &tampered).is_none());
    }
}
