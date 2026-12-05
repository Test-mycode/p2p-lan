//! Commands sent from the UI into the running core.

use crate::config::RoomSpec;
use ant_quic::PeerId;

#[derive(Clone, Debug)]
pub enum RoomCommand {
    Add(RoomSpec),
    Remove([u8; 32]),
    AttachTun([u8; 32]),
}

#[derive(Clone, Debug)]
pub enum CoreCommand {
    /// Keep this peer connected; dial immediately if needed and retry on loss.
    Connect(String),
    /// Unpin and disconnect this peer.
    Disconnect(String),
}

/// Parse the 64-char hex PeerId shown in status into a PeerId.
pub fn parse_peer_hex(s: &str) -> Option<PeerId> {
    let bytes = s.as_bytes();
    if bytes.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, chunk) in bytes.chunks_exact(2).enumerate() {
        let hi = (chunk[0] as char).to_digit(16)?;
        let lo = (chunk[1] as char).to_digit(16)?;
        out[i] = ((hi << 4) | lo) as u8;
    }
    Some(PeerId(out))
}
