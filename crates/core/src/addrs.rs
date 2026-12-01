//! Local address classification and stable candidate ordering.
//!
//! `advertise` is an operator hint, not proof of a public mapping. Observed
//! addresses come from ant-quic `OBSERVED_ADDRESS`/UPnP and are ordered before
//! the local hint so a stale `advertise` port cannot hide the real mapping.

use ant_quic::reachability::{ReachabilityScope, socket_addr_scope};
use std::net::SocketAddr;

#[derive(Clone, Debug, Default)]
pub struct LocalAddrs {
    pub listen: Option<SocketAddr>,
    /// Explicit `advertise` from config. Only useful when the port is mapped.
    pub advertise: Option<SocketAddr>,
    /// Local interface address derived from the route to a known seed.
    pub derived: Option<SocketAddr>,
    /// Addresses observed by peers / UPnP.
    pub observed: Vec<SocketAddr>,
    pub revision: u64,
}

impl LocalAddrs {
    pub fn new(
        listen: Option<SocketAddr>,
        advertise: Option<SocketAddr>,
        derived: Option<SocketAddr>,
        observed: Vec<SocketAddr>,
    ) -> Self {
        let mut out = Self {
            listen,
            advertise,
            derived,
            observed: Vec::new(),
            revision: 0,
        };
        out.replace_observed(observed);
        out
    }

    /// Update the observed set; returns true when the deduplicated set changed.
    pub fn replace_observed(&mut self, observed: Vec<SocketAddr>) -> bool {
        let mut observed = observed;
        dedupe_addrs(&mut observed);
        observed.sort_by_key(|addr| (scope_rank(*addr), *addr));
        if self.observed == observed {
            return false;
        }
        self.observed = observed;
        self.revision = self.revision.saturating_add(1);
        true
    }

    /// Dialable hints in priority order:
    /// observed global -> explicit advertise -> derived local -> observed local.
    pub fn candidates(&self) -> Vec<SocketAddr> {
        let mut out = Vec::new();
        for addr in &self.observed {
            if scope_rank(*addr) == 0 {
                out.push(*addr);
            }
        }
        if let Some(addr) = self.advertise {
            // Once a peer has observed our public source port, a stale
            // operator hint with the same IP but the local listen port would
            // only cause failed dial attempts.
            let conflicts_with_observed = self.observed.iter().any(|observed| {
                scope_rank(*observed) == 0
                    && observed.ip() == addr.ip()
                    && observed.port() != addr.port()
            });
            if !conflicts_with_observed {
                out.push(addr);
            }
        }
        if let Some(addr) = self.derived {
            out.push(addr);
        }
        for addr in &self.observed {
            if scope_rank(*addr) != 0 {
                out.push(*addr);
            }
        }
        dedupe_addrs(&mut out);
        out
    }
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
    use std::net::{IpAddr, Ipv4Addr};

    fn addr(ip: [u8; 4], port: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::from(ip)), port)
    }

    #[test]
    fn observed_global_drops_stale_advertise_port() {
        let local = LocalAddrs::new(
            Some(addr([0, 0, 0, 0], 9000)),
            Some(addr([114, 86, 137, 31], 9000)),
            Some(addr([192, 168, 1, 2], 9000)),
            vec![addr([114, 86, 137, 31], 51234)],
        );
        let candidates = local.candidates();
        assert_eq!(candidates[0], addr([114, 86, 137, 31], 51234));
        assert!(!candidates.contains(&addr([114, 86, 137, 31], 9000)));
        assert!(candidates.contains(&addr([192, 168, 1, 2], 9000)));
    }

    #[test]
    fn advertise_is_kept_for_a_different_public_ip() {
        let local = LocalAddrs::new(
            None,
            Some(addr([114, 86, 137, 31], 9000)),
            None,
            vec![addr([203, 0, 113, 7], 51234)],
        );
        assert!(local.candidates().contains(&addr([114, 86, 137, 31], 9000)));
    }

    #[test]
    fn observed_update_is_deduplicated_and_stable() {
        let mut local = LocalAddrs::new(
            None,
            None,
            None,
            vec![
                addr([114, 86, 137, 31], 51234),
                addr([114, 86, 137, 31], 51234),
            ],
        );
        assert_eq!(local.observed.len(), 1);
        let first = local.candidates();
        assert!(!local.replace_observed(vec![addr([114, 86, 137, 31], 51234)]));
        assert_eq!(local.candidates(), first);
    }
}
