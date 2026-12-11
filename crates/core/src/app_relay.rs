//! One-hop application-level relay envelope.
//!
//! Wire format:
//!
//! ```text
//! [0x00][room_tag: 8][raw IPv4 packet]
//! ```
//!
//! The marker is not a valid IPv4 version/IHL byte, so it cannot collide with
//! the direct data-plane packets. There is no MAC: the relay hop is an
//! authenticated QUIC peer and validates the original source IPv4 against the
//! sending peer before forwarding. The final receiver accepts relay envelopes
//! only from its tree parent/root (or the source peer itself).

use bytes::{Bytes, BytesMut};

/// First byte of a relay envelope. Not a valid IPv4 version/IHL pair.
pub(crate) const MARKER: u8 = 0;
/// Marker + 8-byte room tag.
pub(crate) const HEADER_LEN: usize = 9;

pub(crate) type RoomTag = [u8; 8];

pub(crate) fn room_tag(room_id: &[u8; 32]) -> RoomTag {
    let mut tag = [0u8; 8];
    tag.copy_from_slice(&room_id[..8]);
    tag
}

/// Wrap a raw IPv4 packet with the 9-byte relay header.
pub(crate) fn encode(tag: RoomTag, packet: &Bytes) -> Bytes {
    let mut out = BytesMut::with_capacity(HEADER_LEN + packet.len());
    out.extend_from_slice(&[MARKER]);
    out.extend_from_slice(&tag);
    out.extend_from_slice(packet);
    out.freeze()
}

/// Return `(room_tag, raw_ipv4)` for a relay envelope, or `None` for a direct
/// data-plane packet / malformed envelope.
pub(crate) fn decode(packet: &Bytes) -> Option<(RoomTag, Bytes)> {
    if packet.len() <= HEADER_LEN || packet[0] != MARKER {
        return None;
    }
    let payload = packet.slice(HEADER_LEN..);
    if payload.len() < 20 || payload[0] >> 4 != 4 {
        return None;
    }
    let mut tag = [0u8; 8];
    tag.copy_from_slice(&packet[1..HEADER_LEN]);
    Some((tag, payload))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ipv4_packet(src: u8, dst: u8) -> Bytes {
        let mut p = vec![0u8; 20];
        p[0] = 0x45;
        p[12] = src;
        p[16] = dst;
        Bytes::from(p)
    }

    #[test]
    fn round_trip_preserves_ipv4_payload() {
        let tag = room_tag(&[7u8; 32]);
        let ip = ipv4_packet(1, 2);
        let envelope = encode(tag, &ip);
        assert_eq!(envelope.len(), ip.len() + HEADER_LEN);
        let (decoded_tag, decoded_ip) = decode(&envelope).expect("relay envelope");
        assert_eq!(decoded_tag, tag);
        assert_eq!(decoded_ip, ip);
    }

    #[test]
    fn direct_ipv4_is_not_mistaken_for_envelope() {
        let ip = ipv4_packet(1, 2);
        assert!(decode(&ip).is_none());
    }

    #[test]
    fn malformed_envelope_is_rejected() {
        let tag = room_tag(&[1u8; 32]);
        assert!(decode(&encode(tag, &Bytes::from_static(&[0x45]))).is_none());
        assert!(decode(&Bytes::from_static(&[MARKER; 8])).is_none());
    }
}
