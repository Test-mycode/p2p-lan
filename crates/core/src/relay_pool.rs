//! Deterministic relay meeting-point selection.
//!
//! The pool is configured by `relay_nodes`. Both ends of a pair rotate the
//! same canonical address set by the same pair hash, so they choose the same
//! primary MASQUE relay without an extra control exchange. Remaining relays
//! are kept as ordered fallbacks.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone, Debug, Default)]
pub struct RelayPool {
    addrs: Vec<SocketAddr>,
    health: Arc<Mutex<std::collections::HashMap<SocketAddr, RelayHealth>>>,
}

#[derive(Clone, Copy, Debug)]
pub struct RelayHealth {
    pub rtt: Option<Duration>,
    pub loss: f64,
    pub failures: u32,
    pub last_ok: Option<Instant>,
}

impl Default for RelayHealth {
    fn default() -> Self {
        Self {
            rtt: None,
            loss: 0.0,
            failures: 0,
            last_ok: None,
        }
    }
}

impl RelayPool {
    pub fn new(mut addrs: Vec<SocketAddr>) -> Self {
        addrs.sort();
        addrs.dedup();
        Self {
            addrs,
            health: Arc::new(Mutex::new(std::collections::HashMap::new())),
        }
    }

    pub fn addresses(&self) -> Vec<SocketAddr> {
        self.addrs.clone()
    }

    pub fn len(&self) -> usize {
        self.addrs.len()
    }

    pub fn record_probe(&self, addr: SocketAddr, rtt: Option<Duration>, loss: f64, ok: bool) {
        let mut health = self.health.lock().expect("relay health poisoned");
        let entry = health.entry(addr).or_default();
        if ok {
            entry.rtt = rtt.or(entry.rtt);
            entry.loss = loss;
            entry.failures = 0;
            entry.last_ok = Some(Instant::now());
        } else {
            entry.failures = entry.failures.saturating_add(1);
        }
    }

    fn score(health: Option<RelayHealth>) -> Duration {
        let Some(h) = health else {
            return Duration::from_secs(1);
        };
        let loss_penalty = Duration::from_millis((h.loss.clamp(0.0, 1.0) * 500.0) as u64);
        let failure_penalty = Duration::from_millis(u64::from(h.failures) * 200);
        h.rtt
            .unwrap_or(Duration::from_secs(1))
            .saturating_add(loss_penalty)
            .saturating_add(failure_penalty)
    }

    /// Stable order for one peer pair. `self_peer` and `target` are sorted so
    /// both directions compute the same meeting relay. The primary is the
    /// pair hash over the complete canonical candidate set; local health must
    /// not change it. Health only orders the fallback tail.
    #[cfg(test)]
    pub fn order_for(&self, self_peer: [u8; 32], target: [u8; 32]) -> Vec<SocketAddr> {
        self.order_candidates(self.addrs.clone(), self_peer, target)
    }

    pub fn order_candidates(
        &self,
        mut addrs: Vec<SocketAddr>,
        self_peer: [u8; 32],
        target: [u8; 32],
    ) -> Vec<SocketAddr> {
        addrs.sort();
        addrs.dedup();
        if addrs.len() <= 1 {
            return addrs;
        }
        let health = self.health.lock().expect("relay health poisoned");
        let mut pair = [self_peer, target];
        pair.sort_unstable();
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"relay-meeting-v3");
        hasher.update(&pair[0]);
        hasher.update(&pair[1]);
        let digest = hasher.finalize();
        let index = u32::from_be_bytes(digest.as_bytes()[..4].try_into().expect("4 bytes"))
            as usize
            % addrs.len();
        let primary = addrs[index];
        let mut rest: Vec<_> = addrs
            .iter()
            .copied()
            .filter(|addr| *addr != primary)
            .filter(|addr| health.get(addr).is_none_or(|h| h.failures < 3))
            .collect();
        rest.sort_by_key(|addr| Self::score(health.get(addr).copied()));
        let mut out = Vec::with_capacity(rest.len() + 1);
        out.push(primary);
        out.extend(rest);
        out
    }

    #[cfg(test)]
    pub fn primary_for(&self, self_peer: [u8; 32], target: [u8; 32]) -> Option<SocketAddr> {
        self.order_for(self_peer, target).into_iter().next()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};

    fn addr(last: u8) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, last)), 4010)
    }

    #[test]
    fn both_directions_pick_the_same_meeting_relay() {
        let pool = RelayPool::new(vec![addr(1), addr(2), addr(3)]);
        let a = [7u8; 32];
        let b = [9u8; 32];
        assert_eq!(pool.order_for(a, b), pool.order_for(b, a));
        assert_eq!(pool.primary_for(a, b), pool.primary_for(b, a));
    }

    #[test]
    fn different_pairs_can_use_different_relays() {
        let pool = RelayPool::new(vec![addr(1), addr(2), addr(3), addr(4)]);
        let a = [1u8; 32];
        let mut primaries = std::collections::HashSet::new();
        for target in [2u8, 3, 4, 5, 6, 7, 8, 9] {
            primaries.insert(pool.primary_for(a, [target; 32]));
        }
        assert!(primaries.len() > 1);
    }

    #[test]
    fn order_contains_every_relay_once() {
        let pool = RelayPool::new(vec![addr(3), addr(1), addr(2), addr(1)]);
        let order = pool.order_for([1u8; 32], [2u8; 32]);
        assert_eq!(order.len(), 3);
        let unique: std::collections::HashSet<_> = order.iter().copied().collect();
        assert_eq!(unique.len(), 3);
    }
}

/// Relay-capability advertisements received from room members.
#[derive(Default)]
pub struct RelayDirectory {
    endpoints: std::collections::HashMap<[u8; 32], (Vec<SocketAddr>, std::time::Instant)>,
}

impl RelayDirectory {
    pub fn record(&mut self, peer: [u8; 32], endpoint: SocketAddr, now: std::time::Instant) {
        let entry = self.endpoints.entry(peer).or_insert_with(|| (Vec::new(), now));
        if !entry.0.contains(&endpoint) {
            entry.0.push(endpoint);
        }
        entry.1 = now;
    }

    pub fn record_candidates(&mut self, peer: [u8; 32], endpoints: Vec<SocketAddr>, now: std::time::Instant) {
        // A fresh candidate list replaces the sender's previous list, so
        // removing a relay from configuration also removes it from peers.
        self.endpoints.insert(peer, (endpoints, now));
    }

    pub fn prune(&mut self, ttl: std::time::Duration, now: std::time::Instant) {
        self.endpoints
            .retain(|_, (_, seen)| now.duration_since(*seen) <= ttl);
    }

    pub fn endpoints(&self, exclude: &[[u8; 32]]) -> Vec<SocketAddr> {
        let mut out: Vec<_> = self
            .endpoints
            .iter()
            .filter(|(peer, _)| !exclude.contains(peer))
            .flat_map(|(_, (addrs, _))| addrs.iter().copied())
            .collect();
        out.sort();
        out.dedup();
        out
    }
}
