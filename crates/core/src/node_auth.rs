//! Node admission authentication.
//!
//! The room password protects room state; this separate node password gates
//! transport peers before they can enter room PubSub/roster membership.
//! Messages travel on the gossip Bulk stream so they do not depend on topic
//! peers having admitted the caller yet.

use crate::protocol::mac;
use anyhow::{Context, Result};
use argon2::Argon2;
use bytes::Bytes;
use rand::Rng;
use saorsa_gossip::transport::{
    BulkHandler, GossipStreamType, GossipTransport, LinkResult, UdpTransportAdapter,
};
use saorsa_gossip::types::PeerId as GossipPeerId;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const AUTH_MAGIC: &[u8; 8] = b"P2PAUTH1";
const AUTH_VERSION: u8 = 1;

#[derive(Debug, Serialize, Deserialize)]
enum AuthMsg {
    Hello {
        peer: [u8; 32],
        to: [u8; 32],
        nonce: [u8; 16],
        mac: [u8; 32],
    },
    Resp {
        server: [u8; 32],
        client: [u8; 32],
        nonce: [u8; 16],
        accepted: bool,
        reason: String,
        mac: [u8; 32],
    },
}

fn encode(msg: &AuthMsg) -> Vec<u8> {
    let mut out = Vec::with_capacity(160);
    out.extend_from_slice(AUTH_MAGIC);
    out.push(AUTH_VERSION);
    out.extend_from_slice(&serde_json::to_vec(msg).expect("auth serialization"));
    out
}

fn decode(bytes: &[u8]) -> Option<AuthMsg> {
    if bytes.len() <= AUTH_MAGIC.len() + 1 || &bytes[..AUTH_MAGIC.len()] != AUTH_MAGIC {
        return None;
    }
    if bytes[AUTH_MAGIC.len()] != AUTH_VERSION {
        return None;
    }
    serde_json::from_slice(&bytes[AUTH_MAGIC.len() + 1..]).ok()
}

pub struct NodeAuth {
    transport: Arc<UdpTransportAdapter>,
    local: [u8; 32],
    password: Option<String>,
    admitted: Mutex<HashSet<[u8; 32]>>,
    keys: Mutex<HashMap<[u8; 32], [u8; 32]>>,
    pending: Mutex<HashMap<[u8; 32], [u8; 16]>>,
    /// Per-peer next auth attempt and current backoff.
    retry: Mutex<HashMap<[u8; 32], (Instant, Duration)>>,
    inbound_rate: Mutex<HashMap<[u8; 32], (Instant, u32)>>,
}

impl NodeAuth {
    pub fn new(
        transport: Arc<UdpTransportAdapter>,
        local: [u8; 32],
        password: Option<String>,
    ) -> Arc<Self> {
        Arc::new(Self {
            transport,
            local,
            password: password.filter(|p| !p.trim().is_empty()),
            admitted: Mutex::new(HashSet::new()),
            keys: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            retry: Mutex::new(HashMap::new()),
            inbound_rate: Mutex::new(HashMap::new()),
        })
    }

    pub fn enabled(&self) -> bool {
        self.password.is_some()
    }

    pub fn is_admitted(&self, peer: &GossipPeerId) -> bool {
        if !self.enabled() {
            return true;
        }
        self.admitted
            .lock()
            .map(|set| set.contains(&peer.to_bytes()))
            .unwrap_or(false)
    }

    fn admit(&self, peer: [u8; 32]) -> bool {
        let inserted = self
            .admitted
            .lock()
            .map(|mut set| set.insert(peer))
            .unwrap_or(false);
        if let Ok(mut retry) = self.retry.lock() {
            retry.remove(&peer);
        }
        inserted
    }

    fn key_for(&self, peer: [u8; 32]) -> Option<[u8; 32]> {
        if let Ok(keys) = self.keys.lock()
            && let Some(key) = keys.get(&peer)
        {
            return Some(*key);
        }
        let password = self.password.as_deref()?;
        let mut key = [0u8; 32];
        Argon2::default()
            .hash_password_into(password.as_bytes(), &peer[..16], &mut key)
            .ok()?;
        if let Ok(mut keys) = self.keys.lock() {
            keys.insert(peer, key);
        }
        Some(key)
    }

    /// Send an AuthHello to a peer. The peer's AuthResp is processed by
    /// `handle_auth_bulk` from the runtime bulk handler.
    pub async fn send_hello(&self, peer: GossipPeerId) -> Result<()> {
        // The hello key identifies the *sender*; the receiver derives the same
        // key from the claimed peer ID.
        let Some(key) = self.key_for(self.local) else {
            return Ok(());
        };
        let mut nonce = [0u8; 16];
        rand::rng().fill_bytes(&mut nonce);
        let mac = hello_mac(&key, &self.local, &peer.to_bytes(), &nonce);
        if let Ok(mut pending) = self.pending.lock() {
            pending.insert(peer.to_bytes(), nonce);
        }
        let msg = AuthMsg::Hello {
            peer: self.local,
            to: peer.to_bytes(),
            nonce,
            mac,
        };
        self.transport
            .send_to_peer(peer, GossipStreamType::Bulk, Bytes::from(encode(&msg)))
            .await
            .context("send node auth hello")
    }

    /// Process a Bulk-stream auth frame. Returns true when it was an auth frame.
    pub async fn handle_auth_bulk(&self, from: GossipPeerId, data: &[u8]) -> bool {
        let Some(msg) = decode(data) else {
            return false;
        };
        if !self.enabled() {
            return true;
        }
        match msg {
            AuthMsg::Hello {
                peer,
                to,
                nonce,
                mac,
            } => {
                if peer != from.to_bytes() || to != self.local {
                    tracing::warn!(%from, "node auth hello peer/target mismatch");
                    return true;
                }
                let verified = self
                    .key_for(peer)
                    .map(|key| hello_mac(&key, &peer, &self.local, &nonce) == mac)
                    .unwrap_or(false);
                if !verified {
                    // Never return a MAC computed with the real node key on a
                    // failed Hello: that would be an offline password oracle.
                    tracing::warn!(%from, "node auth rejected via hello");
                    return true;
                }
                self.admit(peer);
                if let Some(key) = self.key_for(peer) {
                    let resp = AuthMsg::Resp {
                        server: self.local,
                        client: peer,
                        nonce,
                        accepted: true,
                        reason: String::new(),
                        mac: resp_mac(&key, &peer, &self.local, &nonce, true),
                    };
                    let _ = self
                        .transport
                        .send_to_peer(from, GossipStreamType::Bulk, Bytes::from(encode(&resp)))
                        .await;
                }
                tracing::info!(%from, "node auth accepted via hello");
            }
            AuthMsg::Resp {
                server,
                client,
                nonce,
                accepted,
                reason,
                mac,
            } => {
                if server != from.to_bytes() || client != self.local {
                    tracing::warn!(%from, "node auth response peer/target mismatch");
                    return true;
                }
                let verified = self
                    .key_for(self.local)
                    .map(|key| resp_mac(&key, &self.local, &server, &nonce, accepted) == mac)
                    .unwrap_or(false);
                let pending_matches = self
                    .pending
                    .lock()
                    .map(|p| p.get(&server).is_some_and(|n| *n == nonce))
                    .unwrap_or(false);
                if verified && pending_matches {
                    if let Ok(mut pending) = self.pending.lock() {
                        pending.remove(&server);
                    }
                    if accepted {
                        self.admit(server);
                        tracing::info!(%from, "node auth accepted via response");
                    } else {
                        tracing::warn!(%from, %reason, "node auth rejected by peer");
                    }
                } else {
                    tracing::warn!(%from, "node auth response verification failed");
                }
            }
        }
        true
    }

    /// Periodically authenticate every connected peer until admitted.
    pub fn spawn(self: &Arc<Self>) {
        if !self.enabled() {
            return;
        }
        let auth = Arc::clone(self);
        tokio::spawn(async move {
            const TICK: Duration = Duration::from_millis(200);
            const MAX_BACKOFF: Duration = Duration::from_secs(5);
            loop {
                for (peer, _) in auth.transport.connected_peers().await {
                    if auth.is_admitted(&peer) {
                        continue;
                    }
                    let now = Instant::now();
                    let should_send = {
                        let Ok(mut retry) = auth.retry.lock() else {
                            continue;
                        };
                        match retry.get_mut(&peer.to_bytes()) {
                            Some((next, backoff)) if now >= *next => {
                                *next = now + *backoff;
                                *backoff = backoff.saturating_mul(2).min(MAX_BACKOFF);
                                true
                            }
                            Some(_) => false,
                            None => {
                                // First attempt immediately; then 0.5s, 1s, 2s...
                                retry.insert(
                                    peer.to_bytes(),
                                    (now + Duration::from_millis(500), Duration::from_secs(1)),
                                );
                                true
                            }
                        }
                    };
                    if should_send
                        && let Err(err) = auth.send_hello(peer).await
                    {
                        tracing::debug!(%peer, %err, "node auth hello failed");
                    }
                }
                let prune_now = Instant::now();
                if let Ok(mut rates) = auth.inbound_rate.lock() {
                    rates.retain(|_, (seen, _)| prune_now.duration_since(*seen) <= Duration::from_secs(2));
                }
                tokio::time::sleep(TICK).await;
            }
        });
    }
}

#[async_trait::async_trait]
impl BulkHandler for NodeAuth {
    async fn handle_bulk(&self, peer: ant_quic::PeerId, data: Bytes) -> LinkResult<Option<Bytes>> {
        let peer = GossipPeerId::new(peer.0);
        {
            const WINDOW: Duration = Duration::from_secs(1);
            const MAX_PER_WINDOW: u32 = 32;
            let now = Instant::now();
            let mut rates = self.inbound_rate.lock().expect("node auth rate poisoned");
            let entry = rates.entry(peer.to_bytes()).or_insert((now, 0));
            if now.duration_since(entry.0) > WINDOW {
                *entry = (now, 0);
            }
            if entry.1 >= MAX_PER_WINDOW {
                tracing::warn!(%peer, "node auth inbound rate limited");
                return Ok(None);
            }
            entry.1 = entry.1.saturating_add(1);
        }
        NodeAuth::handle_auth_bulk(self, peer, data.as_ref()).await;
        Ok(None)
    }
}

fn hello_mac(key: &[u8; 32], peer: &[u8; 32], to: &[u8; 32], nonce: &[u8; 16]) -> [u8; 32] {
    mac(key, &[b"node-auth-hello", peer, to, nonce])
}

fn resp_mac(
    key: &[u8; 32],
    client: &[u8; 32],
    server: &[u8; 32],
    nonce: &[u8; 16],
    accepted: bool,
) -> [u8; 32] {
    mac(
        key,
        &[
            b"node-auth-resp",
            client,
            server,
            nonce,
            &[u8::from(accepted)],
        ],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_encoding_rejects_other_streams() {
        let msg = AuthMsg::Hello {
            peer: [1; 32],
            to: [2; 32],
            nonce: [3; 16],
            mac: [4; 32],
        };
        let bytes = encode(&msg);
        assert!(matches!(decode(&bytes), Some(AuthMsg::Hello { .. })));
        assert!(decode(b"P2PLAN01\x01{}").is_none());
    }

    #[test]
    fn hello_and_response_macs_are_domain_separated() {
        let key = [7u8; 32];
        let peer = [1u8; 32];
        let to = [2u8; 32];
        let nonce = [3u8; 16];
        let hello = hello_mac(&key, &peer, &to, &nonce);
        let resp = resp_mac(&key, &peer, &to, &nonce, true);
        assert_ne!(hello, resp);
    }
}
