//! Physical local-address discovery.
//!
//! `netdev` uses netlink/sysfs on Linux/Android and IP Helper on Windows. We
//! only consume `is_physical() + is_up()`: TUN/Wintun/VPN adapters must not be
//! advertised as underlay candidates, otherwise peers dial our own overlay.

use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};

/// All usable IPv4 addresses on physical, up interfaces.
///
/// Link-local, unspecified and non-IPv4 addresses are excluded. The result is
/// sorted and deduplicated so the roster stays stable across refreshes.
pub fn physical_ipv4_addrs() -> Vec<Ipv4Addr> {
    physical_ipv4_addrs_excluding(&[])
}

/// Same as [`physical_ipv4_addrs`] but drops addresses that fall inside one of
/// `excluded` CIDRs. Room/TUN subnets must be excluded to avoid advertising an
/// overlay address as an underlay hint.
pub fn physical_ipv4_addrs_excluding(excluded: &[(Ipv4Addr, u8)]) -> Vec<Ipv4Addr> {
    let mut out = Vec::new();
    for iface in netdev::get_interfaces() {
        if !iface.is_physical() || !iface.is_up() {
            continue;
        }
        for net in &iface.ipv4 {
            let ip = net.addr();
            if ip.is_unspecified() || ip.is_link_local() {
                continue;
            }
            if excluded.iter().any(|(net, len)| cidr_contains(*net, *len, ip)) {
                continue;
            }
            out.push(ip);
        }
    }
    out.sort();
    out.dedup();
    out
}

/// Physical IPv4 addresses paired with the local QUIC/UDP listen port.
pub fn physical_ipv4_endpoints(port: u16, excluded: &[(Ipv4Addr, u8)]) -> Vec<SocketAddr> {
    let addrs = if excluded.is_empty() {
        physical_ipv4_addrs()
    } else {
        physical_ipv4_addrs_excluding(excluded)
    };
    addrs
        .into_iter()
        .map(|ip| SocketAddr::V4(SocketAddrV4::new(ip, port)))
        .collect()
}

fn cidr_contains(net: Ipv4Addr, len: u8, ip: Ipv4Addr) -> bool {
    if len > 32 {
        return false;
    }
    let mask = if len == 0 { 0 } else { u32::MAX << (32 - len) };
    (u32::from(ip) & mask) == (u32::from(net) & mask)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn physical_addrs_are_usable_and_stable() {
        let addrs = physical_ipv4_addrs();
        for ip in &addrs {
            assert!(!ip.is_loopback(), "loopback must be filtered: {ip}");
            assert!(!ip.is_link_local(), "link-local must be filtered: {ip}");
            assert!(!ip.is_unspecified(), "unspecified must be filtered: {ip}");
        }
        let mut sorted = addrs.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(addrs, sorted);
        println!("physical_ipv4_addrs = {addrs:?}");
    }

    #[test]
    fn excluded_cidr_drops_matching_address() {
        let ip = Ipv4Addr::new(192, 168, 1, 2);
        assert!(cidr_contains(Ipv4Addr::new(192, 168, 1, 0), 24, ip));
        assert!(!cidr_contains(Ipv4Addr::new(192, 168, 2, 0), 24, ip));
        assert!(!cidr_contains(Ipv4Addr::new(192, 168, 1, 0), 33, ip));
    }
}
