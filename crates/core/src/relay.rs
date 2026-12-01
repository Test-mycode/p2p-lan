//! Tree relay envelope for M5.
//!
//! Raw TUN packets begin with an IPv4/IPv6 version nibble; relay envelopes
//! begin with this ASCII magic, so the dispatcher can distinguish them without
//! a second datagram type.

const MAGIC: &[u8; 8] = b"P2PRLY01";
const VERSION: u8 = 1;
pub const DEFAULT_TTL: u8 = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayPacket {
    pub dst_peer: [u8; 32],
    pub src_peer: [u8; 32],
    pub ttl: u8,
    pub payload: Vec<u8>,
}

impl RelayPacket {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(MAGIC.len() + 1 + 1 + 64 + self.payload.len());
        out.extend_from_slice(MAGIC);
        out.push(VERSION);
        out.push(self.ttl);
        out.extend_from_slice(&self.dst_peer);
        out.extend_from_slice(&self.src_peer);
        out.extend_from_slice(&self.payload);
        out
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let header = MAGIC.len() + 1 + 1 + 64;
        if bytes.len() < header || &bytes[..MAGIC.len()] != MAGIC {
            return None;
        }
        if bytes[MAGIC.len()] != VERSION {
            return None;
        }
        let ttl = bytes[MAGIC.len() + 1];
        let dst_peer = bytes[MAGIC.len() + 2..MAGIC.len() + 34].try_into().ok()?;
        let src_peer = bytes[MAGIC.len() + 34..MAGIC.len() + 66].try_into().ok()?;
        Some(Self {
            dst_peer,
            src_peer,
            ttl,
            payload: bytes[header..].to_vec(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relay_roundtrip_and_raw_ip_rejection() {
        let packet = RelayPacket {
            dst_peer: [1; 32],
            src_peer: [2; 32],
            ttl: 7,
            payload: vec![4, 5, 6],
        };
        let bytes = packet.encode();
        assert_eq!(RelayPacket::decode(&bytes), Some(packet));
        assert!(RelayPacket::decode(&[0x45, 0, 0, 0]).is_none());
    }
}
