//! Room coordinates and bootstrap IP allocation.
//!
//! The control-plane transport is `room_pubsub`; this module only keeps the
//! small pieces shared with the TUN/data plane.

use crate::protocol::{auto_candidate, is_reserved, validate_ip};
use ant_quic::PeerId;
use anyhow::{Result, bail};
use std::net::Ipv4Addr;

#[derive(Clone, Copy, Debug)]
pub(crate) struct RoomCtx {
    pub room: [u8; 32],
    pub key: [u8; 32],
    pub self_peer: PeerId,
    pub net: Ipv4Addr,
    pub net_len: u8,
}

pub(crate) fn choose_bootstrap_ip(
    fixed: Option<Ipv4Addr>,
    preferred: Option<Ipv4Addr>,
    ctx: RoomCtx,
) -> Result<Ipv4Addr> {
    if let Some(ip) = fixed {
        validate_ip(ip, ctx.net, ctx.net_len)?;
        return Ok(ip);
    }
    if let Some(ip) = preferred
        && validate_ip(ip, ctx.net, ctx.net_len).is_ok()
        && !is_reserved(ip, ctx.net, ctx.net_len)
    {
        return Ok(ip);
    }
    for attempt in 0..100u32 {
        let ip = auto_candidate(ctx.net, ctx.net_len, &ctx.key, &ctx.self_peer.0, attempt);
        if !is_reserved(ip, ctx.net, ctx.net_len) {
            return Ok(ip);
        }
    }
    bail!("no free automatic IP for bootstrap")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::ip_in_subnet;

    fn ctx() -> RoomCtx {
        RoomCtx {
            room: [1; 32],
            key: [2; 32],
            self_peer: PeerId([3; 32]),
            net: Ipv4Addr::new(10, 42, 0, 0),
            net_len: 24,
        }
    }

    #[test]
    fn bootstrap_prefers_last_ip() {
        let last = Ipv4Addr::new(10, 42, 0, 77);
        assert_eq!(
            choose_bootstrap_ip(None, Some(last), ctx()).unwrap(),
            last
        );
    }

    #[test]
    fn bootstrap_ignores_invalid_last_ip() {
        let last = Ipv4Addr::new(10, 43, 0, 77);
        let chosen = choose_bootstrap_ip(None, Some(last), ctx()).unwrap();
        assert_ne!(chosen, last);
        assert!(ip_in_subnet(chosen, ctx().net, ctx().net_len));
    }

    #[test]
    fn fixed_ip_beats_last_ip() {
        let fixed = Ipv4Addr::new(10, 42, 0, 9);
        let last = Ipv4Addr::new(10, 42, 0, 77);
        assert_eq!(
            choose_bootstrap_ip(Some(fixed), Some(last), ctx()).unwrap(),
            fixed
        );
    }
}
