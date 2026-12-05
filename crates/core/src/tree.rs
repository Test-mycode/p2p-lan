//! M3 control tree state.
//!
//! This is deliberately only the control tree. It does not forward data.
//! Messages are carried by the room PubSub and authenticated/sealed by the
//! room key; this module only validates tree shape, leases and parent choice.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

pub const TREE_LEASE: Duration = Duration::from_secs(20);
pub const MAX_TREE_CHILDREN: usize = 8;
pub const MAX_TREE_CHILDREN_LIMIT: usize = 64;
pub const MAX_ADVERT_HOPS: u8 = 3;
pub const AUTO_ROOT_GRACE: Duration = Duration::from_secs(60);
const JOIN_RETRY: Duration = Duration::from_secs(2);
const ADVERT_TTL: Duration = Duration::from_secs(45);

#[derive(Clone, Debug)]
struct Advert {
    root: [u8; 32],
    epoch: u64,
    depth: u32,
    path: Vec<[u8; 32]>,
    children: u32,
    max_children: u32,
    hops: u8,
    seen: Instant,
}

#[derive(Clone, Debug)]
struct PendingJoin {
    parent: [u8; 32],
    nonce: [u8; 16],
    sent: Instant,
}

#[derive(Clone, Debug)]
struct PendingPing {
    parent: [u8; 32],
    nonce: [u8; 16],
    sent: Instant,
}

#[derive(Debug)]
pub struct TreeState {
    pub root: Option<[u8; 32]>,
    pub root_epoch: u64,
    pub parent: Option<[u8; 32]>,
    pub depth: u32,
    pub path: Vec<[u8; 32]>,
    pub children: HashMap<[u8; 32], Instant>,
    pub max_children: usize,
    /// Alternate parent/root connections kept warm for observer and fallback.
    pub backups: Vec<[u8; 32]>,
    pub reparents: u64,
    pub probe_timeouts: u64,
    pub promotions: u64,
    rootless_since: Option<Instant>,
    parent_seen: Option<Instant>,
    adverts: HashMap<[u8; 32], Advert>,
    pending: Option<PendingJoin>,
    pending_ping: Option<PendingPing>,
}

impl Default for TreeState {
    fn default() -> Self {
        Self {
            root: None,
            root_epoch: 0,
            parent: None,
            depth: 0,
            path: Vec::new(),
            children: HashMap::new(),
            max_children: MAX_TREE_CHILDREN,
            backups: Vec::new(),
            reparents: 0,
            probe_timeouts: 0,
            promotions: 0,
            rootless_since: None,
            parent_seen: None,
            adverts: HashMap::new(),
            pending: None,
            pending_ping: None,
        }
    }
}

impl TreeState {
    pub fn new(max_children: usize) -> Self {
        Self {
            max_children: max_children.clamp(1, MAX_TREE_CHILDREN_LIMIT),
            ..Self::default()
        }
    }

    pub fn new_root(root: [u8; 32], epoch: u64, max_children: usize) -> Self {
        let mut tree = Self::new(max_children);
        tree.root = Some(root);
        tree.root_epoch = epoch;
        tree.path = vec![root];
        tree
    }

    pub fn is_root(&self, peer: &[u8; 32]) -> bool {
        self.parent.is_none() && self.root == Some(*peer)
    }

    /// Current advert, if this node is attached to a root.
    pub fn advert(&self) -> Option<([u8; 32], u64, u32, Vec<[u8; 32]>)> {
        let root = self.root?;
        if self.path.is_empty() || self.path[0] != root {
            return None;
        }
        Some((root, self.root_epoch, self.depth, self.path.clone()))
    }

    #[allow(clippy::too_many_arguments)]
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn observe_advert(
        &mut self,
        peer: [u8; 32],
        root: [u8; 32],
        epoch: u64,
        depth: u32,
        path: Vec<[u8; 32]>,
        children: u32,
        max_children: u32,
        now: Instant,
    ) -> bool {
        self.observe_advert_hops(
            peer,
            root,
            epoch,
            depth,
            path,
            children,
            max_children,
            0,
            now,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn observe_advert_hops(
        &mut self,
        peer: [u8; 32],
        root: [u8; 32],
        epoch: u64,
        depth: u32,
        path: Vec<[u8; 32]>,
        children: u32,
        max_children: u32,
        hops: u8,
        now: Instant,
    ) -> bool {
        if !valid_path(&path, root, peer, depth) {
            return false;
        }
        self.adverts.insert(
            peer,
            Advert {
                root,
                epoch,
                depth,
                path,
                children,
                max_children,
                hops,
                seen: now,
            },
        );
        true
    }

    pub fn mark_rootless(&mut self, now: Instant) {
        if self.root.is_none() && self.parent.is_none() && self.rootless_since.is_none() {
            self.rootless_since = Some(now);
        }
    }

    pub fn clear_rootless(&mut self) {
        self.rootless_since = None;
    }

    pub fn should_promote_root(&self, now: Instant) -> bool {
        self.root.is_none()
            && self.parent.is_none()
            && self
                .rootless_since
                .is_some_and(|since| now.duration_since(since) >= AUTO_ROOT_GRACE)
    }

    pub fn promote_root(&mut self, self_peer: [u8; 32], epoch: u64) -> bool {
        if self.root.is_some() || self.parent.is_some() {
            return false;
        }
        self.root = Some(self_peer);
        self.root_epoch = epoch;
        self.path = vec![self_peer];
        self.depth = 0;
        self.rootless_since = None;
        self.promotions = self.promotions.saturating_add(1);
        true
    }

    /// Refresh the parent lease only from a direct parent message. Forwarded
    /// adverts must not keep a dead parent alive.
    pub fn mark_parent_seen(&mut self, peer: [u8; 32], now: Instant) {
        if self.parent == Some(peer) {
            self.parent_seen = Some(now);
        }
    }

    pub fn should_probe_parent(&self, now: Instant, after: Duration) -> bool {
        self.parent.is_some()
            && self.pending_ping.is_none()
            && self
                .parent_seen
                .is_none_or(|seen| now.duration_since(seen) >= after)
    }

    pub fn record_ping(&mut self, parent: [u8; 32], nonce: [u8; 16], now: Instant) {
        self.pending_ping = Some(PendingPing {
            parent,
            nonce,
            sent: now,
        });
    }

    pub fn ping_expired(&self, now: Instant, timeout: Duration) -> Option<[u8; 32]> {
        self.pending_ping
            .as_ref()
            .filter(|ping| now.duration_since(ping.sent) >= timeout)
            .map(|ping| ping.parent)
    }

    pub fn accept_pong(&mut self, parent: [u8; 32], nonce: [u8; 16], now: Instant) -> bool {
        let matches = self
            .pending_ping
            .as_ref()
            .is_some_and(|ping| ping.parent == parent && ping.nonce == nonce);
        if matches {
            self.pending_ping = None;
            self.mark_parent_seen(parent, now);
        }
        matches
    }

    /// Choose the least loaded valid parent. Load is the child count advertised
    /// by the candidate, so a room with several roots spreads new nodes across
    /// roots instead of always filling the smallest root id first.
    pub fn select_parent(&self, self_peer: &[u8; 32], now: Instant) -> Option<[u8; 32]> {
        self.adverts
            .iter()
            .filter(|(_, advert)| now.duration_since(advert.seen) <= ADVERT_TTL)
            .filter(|(_, advert)| advert.max_children == 0 || advert.children < advert.max_children)
            .filter(|(peer, advert)| {
                *peer != self_peer
                    && !advert.path.contains(self_peer)
                    && advert.path.last() == Some(*peer)
                    && valid_path(&advert.path, advert.root, **peer, advert.depth)
            })
            .min_by_key(|(peer, advert)| {
                (
                    advert.children,
                    advert.depth,
                    root_affinity(self_peer, advert.root),
                    advert.root,
                    **peer,
                )
            })
            .map(|(peer, _)| *peer)
    }

    /// Adverts still within the forwarding hop budget. Each node re-publishes
    /// them with `hops + 1`, so cross-tree/deeper targets are discoverable
    /// without an unbounded all-advert flood.
    pub fn forwardable_adverts(
        &self,
        max_hops: u8,
        now: Instant,
    ) -> Vec<([u8; 32], [u8; 32], u64, u32, Vec<[u8; 32]>, u32, u32, u8)> {
        self.adverts
            .iter()
            .filter(|(_, advert)| {
                advert.hops < max_hops && now.duration_since(advert.seen) <= ADVERT_TTL
            })
            .map(|(peer, advert)| {
                (
                    *peer,
                    advert.root,
                    advert.epoch,
                    advert.depth,
                    advert.path.clone(),
                    advert.children,
                    advert.max_children,
                    advert.hops,
                )
            })
            .collect()
    }

    /// Alternate parent candidates to keep connected as observers/backups.
    /// They are not joined; the connection provides an extra OBSERVED_ADDRESS
    /// source and makes failover faster when the primary parent dies.
    pub fn select_backup_parents(
        &self,
        self_peer: &[u8; 32],
        exclude: Option<[u8; 32]>,
        limit: usize,
        now: Instant,
    ) -> Vec<[u8; 32]> {
        let mut candidates: Vec<_> = self
            .adverts
            .iter()
            .filter(|(_, advert)| now.duration_since(advert.seen) <= ADVERT_TTL)
            .filter(|(_, advert)| advert.max_children == 0 || advert.children < advert.max_children)
            .filter(|(peer, advert)| {
                *peer != self_peer
                    && exclude != Some(**peer)
                    && exclude != Some(advert.root)
                    && self.root != Some(advert.root)
                    && !advert.path.contains(self_peer)
                    && advert.path.last() == Some(*peer)
                    && valid_path(&advert.path, advert.root, **peer, advert.depth)
            })
            .map(|(peer, advert)| {
                // Prefer a root observer over a shallow leaf: roots give the
                // best cross-tree data path and failover target.
                (advert.depth, advert.children, advert.root, *peer)
            })
            .collect();
        candidates.sort_unstable();
        candidates
            .into_iter()
            .take(limit)
            .map(|(_, _, _, peer)| peer)
            .collect()
    }

    pub fn valid_backups(&self) -> Vec<[u8; 32]> {
        let now = Instant::now();
        self.backups
            .iter()
            .copied()
            .filter(|peer| {
                Some(*peer) != self.parent
                    && Some(*peer) != self.root
                    && self
                        .adverts
                        .get(peer)
                        .is_some_and(|advert| now.duration_since(advert.seen) <= ADVERT_TTL)
            })
            .collect()
    }

    pub fn roots(&self, now: Instant) -> Vec<[u8; 32]> {
        let mut roots: Vec<_> = self
            .adverts
            .iter()
            .filter(|(_, advert)| {
                advert.depth == 0
                    && advert.path.len() == 1
                    && now.duration_since(advert.seen) <= ADVERT_TTL
            })
            .map(|(peer, _)| *peer)
            .collect();
        if self.parent.is_none()
            && let Some(root) = self.root
        {
            roots.push(root);
        }
        roots.sort_unstable();
        roots.dedup();
        roots
    }

    /// Stable relay/hole-punch coordinator for this room. Every node picks the
    /// same lowest root id when their tree views have converged, so A -> C and
    /// C -> A use one meeting point instead of independently selected hops.
    pub fn relay_coordinator(&self, now: Instant) -> Option<[u8; 32]> {
        self.roots(now).into_iter().next().or(self.root)
    }

    pub fn known_adverts(&self) -> Vec<[u8; 32]> {
        let mut peers: Vec<_> = self.adverts.keys().copied().collect();
        peers.sort_unstable();
        peers
    }

    pub fn offer_for(&self, peer: [u8; 32]) -> Option<([u8; 32], u64)> {
        self.adverts
            .get(&peer)
            .map(|advert| (advert.root, advert.epoch))
    }

    pub fn should_send_join(&self, now: Instant) -> bool {
        self.parent.is_none()
            && self
                .pending
                .as_ref()
                .map_or(true, |p| now.duration_since(p.sent) >= JOIN_RETRY)
    }

    pub fn record_join(&mut self, parent: [u8; 32], nonce: [u8; 16], now: Instant) {
        self.pending = Some(PendingJoin {
            parent,
            nonce,
            sent: now,
        });
    }

    pub fn pending_nonce(&self, parent: [u8; 32]) -> Option<[u8; 16]> {
        self.pending
            .as_ref()
            .filter(|p| p.parent == parent)
            .map(|p| p.nonce)
    }

    pub fn clear_pending(&mut self) {
        self.pending = None;
    }

    pub fn accept(
        &mut self,
        parent: [u8; 32],
        root: [u8; 32],
        epoch: u64,
        depth: u32,
        path: Vec<[u8; 32]>,
        self_peer: [u8; 32],
        now: Instant,
    ) -> bool {
        if !valid_path(&path, root, self_peer, depth) {
            return false;
        }
        if path.len() < 2 || path[path.len() - 2] != parent {
            return false;
        }
        if path.contains(&self_peer) && path.last() != Some(&self_peer) {
            return false;
        }
        self.root = Some(root);
        self.root_epoch = epoch;
        self.parent = Some(parent);
        self.depth = depth;
        self.path = path;
        self.parent_seen = Some(now);
        self.pending = None;
        self.pending_ping = None;
        self.rootless_since = None;
        true
    }

    pub fn clear_parent(&mut self, now: Instant) {
        if let Some(parent) = self.parent.take() {
            self.adverts.remove(&parent);
            self.reparents = self.reparents.saturating_add(1);
        }
        self.pending = None;
        self.pending_ping = None;
        self.parent_seen = None;
        self.root = None;
        self.root_epoch = 0;
        self.path.clear();
        self.depth = 0;
        self.children
            .retain(|_, seen| now.duration_since(*seen) <= TREE_LEASE);
    }

    pub fn parent_expired(&self, now: Instant) -> bool {
        self.parent.is_some()
            && self
                .parent_seen
                .map_or(true, |seen| now.duration_since(seen) > TREE_LEASE)
    }

    pub fn can_accept_child(&self) -> bool {
        self.children.len() < self.max_children
    }

    pub fn touch_child(&mut self, child: [u8; 32], now: Instant) {
        if self.children.contains_key(&child) || self.can_accept_child() {
            self.children.insert(child, now);
        }
    }

    pub fn expire_children(&mut self, now: Instant) {
        self.children
            .retain(|_, seen| now.duration_since(*seen) <= TREE_LEASE);
    }

    pub fn prune_adverts(&mut self, now: Instant) {
        self.adverts
            .retain(|_, advert| now.duration_since(advert.seen) <= ADVERT_TTL);
    }

    pub fn remove_child(&mut self, child: [u8; 32]) {
        self.children.remove(&child);
    }

    pub fn children_sorted(&self) -> Vec<[u8; 32]> {
        let mut out: Vec<_> = self.children.keys().copied().collect();
        out.sort();
        out
    }

    /// Next hop for tree relay. `None` means the target is this node.
    pub fn route_next_hop(&self, self_peer: [u8; 32], target: [u8; 32]) -> Option<[u8; 32]> {
        if target == self_peer {
            return None;
        }
        if let Some(advert) = self.adverts.get(&target) {
            if let Some(pos) = advert.path.iter().position(|node| *node == self_peer) {
                if let Some(next) = advert.path.get(pos + 1) {
                    return Some(*next);
                }
            }
            // Forest data path: a root is not on the target's tree path, so
            // hand the relay to the target's root. Roots keep an observer
            // connection (or dial from roster) for this cross-tree hop.
            if self.parent.is_none()
                && let Some(root) = advert.path.first()
                && *root != self_peer
            {
                return Some(*root);
            }
        }
        if self.children.contains_key(&target) {
            return Some(target);
        }
        self.parent
    }
}

pub fn has_promotion_quorum(total: usize, connected: usize) -> bool {
    // Tiny rooms have no majority to wait for; otherwise require a strict
    // majority to reduce split-brain root promotion.
    total <= 2 || connected.saturating_mul(2) > total
}

fn root_affinity(self_peer: &[u8; 32], root: [u8; 32]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(self_peer);
    hasher.update(&root);
    *hasher.finalize().as_bytes()
}

pub fn valid_path(path: &[[u8; 32]], root: [u8; 32], peer: [u8; 32], depth: u32) -> bool {
    if path.len() != depth as usize + 1 || path.is_empty() {
        return false;
    }
    if path[0] != root || path.last() != Some(&peer) {
        return false;
    }
    let mut seen = HashSet::with_capacity(path.len());
    path.iter().all(|node| seen.insert(*node))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_must_start_at_root_end_at_peer_and_have_no_cycles() {
        let root = [1u8; 32];
        let parent = [2u8; 32];
        let child = [3u8; 32];
        assert!(valid_path(&[root, child], root, child, 1));
        assert!(valid_path(&[root, parent, child], root, child, 2));
        assert!(!valid_path(&[parent, child], root, child, 1));
        assert!(!valid_path(&[root, child, parent, child], root, child, 3));
        assert!(!valid_path(&[root], root, child, 0));
    }

    #[test]
    fn select_parent_prefers_shallower_valid_advert() {
        let now = Instant::now();
        let root = [1u8; 32];
        let parent = [2u8; 32];
        let self_peer = [9u8; 32];
        let mut tree = TreeState::default();
        assert!(tree.observe_advert(root, root, 1, 0, vec![root], 0, 8, now));
        assert!(tree.observe_advert(parent, root, 1, 1, vec![root, parent], 0, 8, now));
        assert_eq!(tree.select_parent(&self_peer, now), Some(root));
        tree.adverts.clear();
        assert!(tree.observe_advert(parent, root, 1, 1, vec![root, parent], 0, 8, now));
        assert_eq!(tree.select_parent(&self_peer, now), Some(parent));
    }

    #[test]
    fn equal_load_roots_are_balanced_by_node_affinity() {
        let now = Instant::now();
        let root_a = [1u8; 32];
        let root_b = [2u8; 32];
        let mut tree = TreeState::new(8);
        assert!(tree.observe_advert(root_a, root_a, 1, 0, vec![root_a], 0, 8, now));
        assert!(tree.observe_advert(root_b, root_b, 1, 0, vec![root_b], 0, 8, now));
        let mut a = 0;
        let mut b = 0;
        for i in 10u8..42 {
            let self_peer = [i; 32];
            match tree.select_parent(&self_peer, now) {
                Some(peer) if peer == root_a => a += 1,
                Some(peer) if peer == root_b => b += 1,
                _ => panic!("no parent"),
            }
        }
        assert!(a > 0 && b > 0, "a={a} b={b}");
    }

    #[test]
    fn select_parent_skips_full_and_prefers_less_loaded_root() {
        let now = Instant::now();
        let root_a = [1u8; 32];
        let root_b = [2u8; 32];
        let self_peer = [9u8; 32];
        let mut tree = TreeState::new(2);
        assert!(tree.observe_advert(root_a, root_a, 1, 0, vec![root_a], 2, 2, now));
        assert!(tree.observe_advert(root_b, root_b, 1, 0, vec![root_b], 0, 2, now));
        assert_eq!(tree.select_parent(&self_peer, now), Some(root_b));

        tree.adverts.clear();
        assert!(tree.observe_advert(root_a, root_a, 1, 0, vec![root_a], 1, 2, now));
        assert!(tree.observe_advert(root_b, root_b, 1, 0, vec![root_b], 2, 2, now));
        assert_eq!(tree.select_parent(&self_peer, now), Some(root_a));
    }

    #[test]
    fn forwarded_advert_does_not_refresh_parent_lease() {
        let now = Instant::now();
        let root = [1u8; 32];
        let parent = [2u8; 32];
        let self_peer = [9u8; 32];
        let mut tree = TreeState::default();
        assert!(tree.accept(
            parent,
            root,
            1,
            2,
            vec![root, parent, self_peer],
            self_peer,
            now
        ));
        let later = now + TREE_LEASE + Duration::from_secs(1);
        assert!(tree.observe_advert(parent, root, 1, 1, vec![root, parent], 0, 8, later));
        assert!(tree.parent_expired(later));
        tree.mark_parent_seen(parent, later);
        assert!(!tree.parent_expired(later));
    }

    #[test]
    fn parent_probe_tracks_timeout_and_pong() {
        let now = Instant::now();
        let root = [1u8; 32];
        let parent = [2u8; 32];
        let self_peer = [9u8; 32];
        let mut tree = TreeState::default();
        assert!(tree.accept(
            parent,
            root,
            1,
            2,
            vec![root, parent, self_peer],
            self_peer,
            now
        ));
        assert!(!tree.should_probe_parent(now, Duration::from_secs(4)));
        let stale = now + Duration::from_secs(5);
        assert!(tree.should_probe_parent(stale, Duration::from_secs(4)));
        let nonce = [7u8; 16];
        tree.record_ping(parent, nonce, stale);
        assert!(!tree.should_probe_parent(stale, Duration::from_secs(4)));
        assert_eq!(
            tree.ping_expired(stale + Duration::from_secs(4), Duration::from_secs(4)),
            Some(parent)
        );
        assert!(!tree.accept_pong(parent, [8u8; 16], stale));
        assert!(tree.accept_pong(parent, nonce, stale));
        assert!(!tree.should_probe_parent(stale, Duration::from_secs(4)));
    }

    #[test]
    fn backup_parents_exclude_primary_full_and_self_paths() {
        let now = Instant::now();
        let root_a = [1u8; 32];
        let root_b = [2u8; 32];
        let full = [4u8; 32];
        let leaf = [5u8; 32];
        let self_peer = [9u8; 32];
        let mut tree = TreeState::new(2);
        assert!(tree.observe_advert(root_a, root_a, 1, 0, vec![root_a], 0, 2, now));
        assert!(tree.observe_advert(root_b, root_b, 1, 0, vec![root_b], 1, 2, now));
        assert!(tree.observe_advert(full, root_b, 1, 1, vec![root_b, full], 2, 2, now));
        assert!(tree.observe_advert(leaf, root_b, 1, 1, vec![root_b, leaf], 0, 2, now));
        let backups = tree.select_backup_parents(&self_peer, Some(root_a), 1, now);
        assert_eq!(backups, vec![root_b]);
        let backups = tree.select_backup_parents(&self_peer, Some(root_a), 2, now);
        assert_eq!(backups.len(), 2);
        assert_eq!(backups[0], root_b);
    }

    #[test]
    fn promotion_quorum_requires_majority_except_tiny_rooms() {
        assert!(has_promotion_quorum(2, 1));
        assert!(!has_promotion_quorum(3, 1));
        assert!(has_promotion_quorum(3, 2));
        assert!(!has_promotion_quorum(4, 2));
        assert!(has_promotion_quorum(4, 3));
    }

    #[test]
    fn rootless_node_promotes_after_grace() {
        let now = Instant::now();
        let self_peer = [7u8; 32];
        let mut tree = TreeState::default();
        tree.mark_rootless(now);
        assert!(!tree.should_promote_root(now + AUTO_ROOT_GRACE - Duration::from_secs(1)));
        assert!(tree.should_promote_root(now + AUTO_ROOT_GRACE));
        assert!(tree.promote_root(self_peer, 42));
        assert_eq!(tree.root, Some(self_peer));
        assert_eq!(tree.path, vec![self_peer]);
        assert_eq!(tree.depth, 0);
        assert_eq!(tree.roots(now), vec![self_peer]);
        assert!(!tree.should_promote_root(now + AUTO_ROOT_GRACE));
    }

    #[test]
    fn roots_lists_only_depth_zero() {
        let now = Instant::now();
        let root_a = [1u8; 32];
        let root_b = [2u8; 32];
        let child = [3u8; 32];
        let mut tree = TreeState::new(8);
        assert!(tree.observe_advert(root_a, root_a, 1, 0, vec![root_a], 0, 8, now));
        assert!(tree.observe_advert(root_b, root_b, 1, 0, vec![root_b], 0, 8, now));
        assert!(tree.observe_advert(child, root_a, 1, 1, vec![root_a, child], 0, 8, now));
        let roots = tree.roots(now);
        assert_eq!(roots, vec![root_a, root_b]);
    }

    #[test]
    fn relay_coordinator_is_the_same_lowest_root_on_every_view() {
        let now = Instant::now();
        let root_a = [1u8; 32];
        let root_b = [2u8; 32];
        let mut tree = TreeState::new(8);
        assert!(tree.observe_advert(root_b, root_b, 1, 0, vec![root_b], 0, 8, now));
        assert!(tree.observe_advert(root_a, root_a, 1, 0, vec![root_a], 0, 8, now));
        assert_eq!(tree.relay_coordinator(now), Some(root_a));
    }

    #[test]
    fn forwardable_adverts_respect_hop_budget() {
        let now = Instant::now();
        let root = [1u8; 32];
        let child = [2u8; 32];
        let mut tree = TreeState::new(8);
        assert!(tree.observe_advert_hops(root, root, 1, 0, vec![root], 0, 8, 0, now));
        assert!(tree.observe_advert_hops(child, root, 1, 1, vec![root, child], 0, 8, 1, now));
        let all: Vec<_> = tree.forwardable_adverts(3, now);
        assert_eq!(all.len(), 2);
        assert!(all.iter().any(|a| a.0 == root && a.7 == 0));
        assert!(all.iter().any(|a| a.0 == child && a.7 == 1));
        let direct: Vec<_> = tree.forwardable_adverts(1, now);
        assert_eq!(direct.len(), 1);
        assert_eq!(direct[0].0, root);
    }

    #[test]
    fn full_parent_still_refreshes_existing_child() {
        let now = Instant::now();
        let mut tree = TreeState::new(1);
        let child = [3u8; 32];
        tree.touch_child(child, now);
        assert!(!tree.can_accept_child());
        let later = now + TREE_LEASE / 2;
        tree.touch_child(child, later);
        assert_eq!(tree.children.get(&child), Some(&later));
    }

    #[test]
    fn root_routes_cross_tree_to_target_root() {
        let now = Instant::now();
        let root_a = [1u8; 32];
        let root_b = [2u8; 32];
        let target = [3u8; 32];
        let mut tree = TreeState::new_root(root_a, 1, 8);
        assert!(tree.observe_advert(root_b, root_b, 2, 0, vec![root_b], 0, 8, now));
        assert!(tree.observe_advert(target, root_b, 2, 1, vec![root_b, target], 0, 8, now));
        assert_eq!(tree.route_next_hop(root_a, target), Some(root_b));
        assert_eq!(tree.route_next_hop(root_a, root_b), Some(root_b));
    }

    #[test]
    fn accept_requires_parent_in_path_and_sets_lease() {
        let now = Instant::now();
        let root = [1u8; 32];
        let parent = [2u8; 32];
        let child = [3u8; 32];
        let mut tree = TreeState::default();
        assert!(tree.accept(parent, root, 1, 2, vec![root, parent, child], child, now));
        assert_eq!(tree.parent, Some(parent));
        assert_eq!(tree.depth, 2);
        assert!(!tree.parent_expired(now + TREE_LEASE / 2));
        assert!(tree.parent_expired(now + TREE_LEASE + Duration::from_secs(1)));
    }

    #[test]
    fn route_next_hop_uses_descendant_path_then_parent() {
        let now = Instant::now();
        let root = [1u8; 32];
        let parent = [2u8; 32];
        let child = [3u8; 32];
        let other = [4u8; 32];
        let mut tree = TreeState::default();
        assert!(tree.observe_advert(child, root, 1, 2, vec![root, parent, child], 0, 8, now));
        assert_eq!(tree.route_next_hop(root, child), Some(parent));
        assert_eq!(tree.route_next_hop(parent, child), Some(child));
        tree.parent = Some(parent);
        assert_eq!(tree.route_next_hop(child, root), Some(parent));
        tree.parent = Some(root);
        assert_eq!(tree.route_next_hop(parent, other), Some(root));
    }
}
