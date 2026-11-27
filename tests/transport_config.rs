//! Verifies that the vendored transport config plumbs mDNS/UPnP fields.

use saorsa_gossip::transport::{UdpTransportAdapter, UdpTransportAdapterConfig};

#[tokio::test]
async fn transport_accepts_mdns_and_upnp_config() {
    let cfg = UdpTransportAdapterConfig::new("127.0.0.1:0".parse().expect("bind"), Vec::new())
        .with_mdns_enabled(true)
        .with_mdns_namespace("p2p-lan-test")
        .with_port_mapping_enabled(true);

    assert_eq!(cfg.mdns_enabled, Some(true));
    assert_eq!(cfg.mdns_namespace.as_deref(), Some("p2p-lan-test"));
    assert_eq!(cfg.port_mapping_enabled, Some(true));

    let transport = UdpTransportAdapter::with_config(cfg, None)
        .await
        .expect("transport with mDNS/UPnP config");
    assert_ne!(transport.peer_id().to_bytes(), [0u8; 32]);
}
