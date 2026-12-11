//! Local address classification and stable candidate ordering.
//!
//! `advertise` is an operator hint. Observed addresses come from ant-quic
//! `OBSERVED_ADDRESS`/UPnP and are path-scoped, so they stay local for
//! diagnostics and are never published in the room roster. Only explicit
//! advertise and local interface addresses are broadcast.

use ant_quic::reachability::{ReachabilityScope, socket_addr_scope};
use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::time::{Duration, Instant};

const OBSERVED_TTL: Duration = Duration::from_secs(10);

#[derive(Clone, Debug, Default)]
pub struct LocalAddrs {
    pub listen: Option<SocketAddr>,
    /// Explicit `advertise` from config. Only useful when the port is mapped.
    pub advertise: Option<SocketAddr>,
    /// Local interface address derived from the route to a known seed.
    pub derived: Option<SocketAddr>,
    /// IPv4 addresses of physical, up interfaces (netdev), paired with the
    /// local listen port. Public/observed addresses still rank first.
    pub physical: Vec<SocketAddr>,
    /// Addresses observed by peers / UPnP.
    pub observed: Vec<SocketAddr>,
    observed_seen: HashMap<SocketAddr, Instant>,
    pub revision: u64,
}

impl LocalAddrs {
    pub fn new(
        listen: Option<SocketAddr>,
        advertise: Option<SocketAddr>,
        derived: Option<SocketAddr>,
        physical: Vec<SocketAddr>,
        observed: Vec<SocketAddr>,
    ) -> Self {
        let mut out = Self {
            listen,
            advertise,
            derived,
            physical: Vec::new(),
            observed: Vec::new(),
            observed_seen: HashMap::new(),
            revision: 0,
        };
        out.replace_physical(physical);
        out.replace_observed(observed);
        out
    }

    /// Replace the physical-interface address set. Returns true when it
    /// changed (order-insensitive).
    pub fn replace_physical(&mut self, mut physical: Vec<SocketAddr>) -> bool {
        physical.retain(|addr| addr.is_ipv4() && !addr.ip().is_loopback());
        physical.sort_by_key(|addr| (scope_rank(*addr), *addr));
        dedupe_addrs(&mut physical);
        if self.physical == physical {
            return false;
        }
        self.physical = physical;
        self.revision = self.revision.saturating_add(1);
        true
    }

    /// Update the observed set; returns true when the deduplicated set changed.
    pub fn replace_observed(&mut self, observed: Vec<SocketAddr>) -> bool {
        let now = Instant::now();
        for addr in observed {
            self.observed_seen.insert(addr, now);
        }
        self.observed_seen
            .retain(|_, seen| now.duration_since(*seen) <= OBSERVED_TTL);
        let mut next: Vec<SocketAddr> = self.observed_seen.keys().copied().collect();
        next.sort_by_key(|addr| (scope_rank(*addr), *addr));
        if self.observed == next {
            return false;
        }
        self.observed = next;
        self.revision = self.revision.saturating_add(1);
        true
    }

    /// Stable addresses that may be published to other room members.
    ///
    /// Observed addresses are deliberately excluded: they are scoped to the
    /// path (local endpoint, remote peer) that observed them and are not
    /// valid dial hints for every room member. Only an explicit advertise
    /// address and local interface addresses are safe to broadcast.
    pub fn broadcast_candidates(&self) -> Vec<SocketAddr> {
        let mut out = Vec::new();
        if let Some(addr) = self.advertise {
            if is_broadcastable(addr) {
                out.push(addr);
            }
        }
        if let Some(addr) = self.derived {
            if is_local_broadcastable(addr) {
                out.push(addr);
            }
        }
        out.extend(
            self.physical
                .iter()
                .copied()
                .filter(|addr| is_local_broadcastable(*addr)),
        );
        dedupe_addrs(&mut out);
        out
    }
}

fn is_local_broadcastable(addr: SocketAddr) -> bool {
    is_broadcastable(addr) && scope_rank(addr) == 1
}

fn is_broadcastable(addr: SocketAddr) -> bool {
    !addr.ip().is_unspecified()
        && !addr.ip().is_loopback()
        && !addr.ip().is_multicast()
        && addr.port() != 0
}

/// Keep only public egress observations and drop relay/peer endpoint IPs.
pub fn filter_observed(
    addrs: Vec<SocketAddr>,
    blocked_ips: &HashSet<IpAddr>,
) -> Vec<SocketAddr> {
    let mut out = addrs;
    out.retain(|addr| scope_rank(*addr) == 0 && !blocked_ips.contains(&addr.ip()));
    dedupe_addrs(&mut out);
    out
}

/// Remove duplicate addresses while preserving the caller's priority order.
pub fn dedupe_addrs(addrs: &mut Vec<SocketAddr>) {
    let mut seen = std::collections::HashSet::new();
    addrs.retain(|addr| seen.insert(*addr));
}

/// Lower is better: global, local network, loopback, unknown.
pub fn scope_rank(addr: SocketAddr) -> u8 {
    match socket_addr_scope(addr) {
        Some(ReachabilityScope::Global) => 0,
        Some(ReachabilityScope::LocalNetwork) => 1,
        Some(ReachabilityScope::Loopback) => 2,
        None => 3,
    }
}

/// Stable sort for remote candidates: global first, otherwise keep the
/// sender's order so observed addresses remain ahead of an explicit hint.
pub fn order_candidates(addrs: &[SocketAddr]) -> Vec<SocketAddr> {
    let mut out = addrs.to_vec();
    out.sort_by_key(|addr| scope_rank(*addr));
    dedupe_addrs(&mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    fn addr(ip: [u8; 4], port: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::from(ip)), port)
    }

    #[test]
    fn observed_filter_drops_relay_and_private_addresses() {
        let relay: IpAddr = "150.158.17.73".parse().unwrap();
        let blocked: HashSet<IpAddr> = [relay].into_iter().collect();
        let addrs = vec![
            addr([39, 144, 107, 223], 6351),
            SocketAddr::new(
                IpAddr::V6("2001:4860:4860::8888".parse::<Ipv6Addr>().unwrap()),
                9000,
            ),
            SocketAddr::new(relay, 52120),
            addr([10, 0, 0, 1], 9000),
        ];
        let filtered = filter_observed(addrs, &blocked);
        assert_eq!(filtered.len(), 2);
        assert!(filtered.iter().any(|a| a.is_ipv4()));
        assert!(filtered.iter().any(|a| a.is_ipv6()));
        assert!(filtered.iter().all(|a| a.ip() != relay));
    }

    #[test]
    fn observed_retains_both_families_between_refreshes() {
        let v4 = addr([39, 144, 107, 223], 6351);
        let v6 = SocketAddr::new(
            IpAddr::V6("2001:4860:4860::8888".parse::<Ipv6Addr>().unwrap()),
            9000,
        );
        let mut local = LocalAddrs::new(None, None, None, Vec::new(), vec![v4]);
        local.replace_observed(vec![v6]);
        assert!(local.observed.contains(&v4));
        assert!(local.observed.contains(&v6));
    }

    #[test]
    fn broadcast_keeps_stable_addresses_and_drops_observed() {
        let advertise = addr([203, 0, 113, 7], 5000);
        let derived = addr([192, 168, 1, 2], 9000);
        let physical = addr([192, 168, 1, 2], 9000);
        let observed = addr([114, 86, 137, 31], 9000);
        let local = LocalAddrs::new(
            Some(addr([0, 0, 0, 0], 0)),
            Some(advertise),
            Some(derived),
            vec![physical, addr([0, 0, 0, 0], 9000)],
            vec![observed],
        );

        let broadcast = local.broadcast_candidates();
        assert!(broadcast.contains(&advertise));
        assert!(broadcast.contains(&derived));
        assert!(!broadcast.contains(&observed));
        assert!(!broadcast.contains(&addr([0, 0, 0, 0], 9000)));
        assert_eq!(broadcast.len(), 2);
    }

    #[test]
    fn broadcast_drops_global_interface_hints_unless_advertised() {
        let public = addr([116, 230, 142, 186], 4011);
        let local = LocalAddrs::new(
            None,
            None,
            Some(public),
            vec![public],
            vec![public],
        );
        assert!(local.broadcast_candidates().is_empty());

        let with_advertise = LocalAddrs::new(
            None,
            Some(public),
            Some(public),
            vec![public],
            Vec::new(),
        );
        assert_eq!(with_advertise.broadcast_candidates(), vec![public]);
    }

    #[test]
    fn observed_update_is_deduplicated_and_stable() {
        let mut local = LocalAddrs::new(
            None,
            None,
            None,
            Vec::new(),
            vec![
                addr([114, 86, 137, 31], 51234),
                addr([114, 86, 137, 31], 51234),
            ],
        );
        assert_eq!(local.observed.len(), 1);
        assert!(!local.replace_observed(vec![addr([114, 86, 137, 31], 51234)]));
        assert_eq!(local.observed.len(), 1);
    }
}
