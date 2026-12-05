//! Linux x64 TUN backend: tun-rs on `/dev/net/tun`.
//!
//! Linux uses tun-rs offload (vnet header + TSO/GSO) on both directions:
//! - read: one syscall can return a GSO super-frame; `recv_multiple` splits it
//!   into ordinary IPv4 packets before they enter the room data plane;
//! - write: every IPv4 packet is prefixed with a zero `virtio_net_hdr`.
//!
//! Keep the TUN packet boundary at IPv4 here: callers never see the vnet
//! header.

use anyhow::{Context, Result};
use std::io::IoSlice;
use std::net::Ipv4Addr;
use std::sync::Arc;
use bytes::Bytes;
use tokio::sync::mpsc;
use tun_rs::{IDEAL_BATCH_SIZE, VIRTIO_NET_HDR_LEN};

/// Per-packet capacity. The room MTU is validated to <= 1400; 4096 leaves room
/// for a single GRO-split packet without growing the 128-buffer batch.
const PACKET_BUF: usize = 4096;

pub struct LinuxTun {
    pub name: String,
    dev: Arc<tun_rs::AsyncDevice>,
}

impl LinuxTun {
    pub fn open(name: &str, ip: Ipv4Addr, mtu: u16) -> Result<Self> {
        let dev = tun_rs::DeviceBuilder::new()
            .name(name)
            .mtu(mtu)
            .offload(true)
            .ipv4(ip, 32, None)
            .build_async()
            .context("create TUN failed (run as root or grant CAP_NET_ADMIN)")?;
        let actual = dev.name().context("read TUN interface name")?;
        Ok(Self {
            name: actual,
            dev: Arc::new(dev),
        })
    }

    /// Spawn an async reader over the offloaded TUN. The library splits GRO
    /// aggregates and writes bare IPv4 packets into `bufs`; we only forward
    /// each packet as a `Vec<u8>` to the existing room pipeline.
    pub fn spawn_reader(&self) -> Result<(mpsc::Receiver<Bytes>, tokio::task::JoinHandle<()>)> {
        let (tx, rx) = mpsc::channel(1024);
        let dev = Arc::clone(&self.dev);
        let reader = tokio::spawn(async move {
            let mut original = vec![0u8; VIRTIO_NET_HDR_LEN + 65_535];
            let mut bufs = vec![vec![0u8; PACKET_BUF]; IDEAL_BATCH_SIZE];
            let mut sizes = vec![0usize; IDEAL_BATCH_SIZE];
            loop {
                match dev
                    .recv_multiple(&mut original, &mut bufs, &mut sizes, 0)
                    .await
                {
                    Ok(n) if n > 0 => {
                        for i in 0..n.min(bufs.len()) {
                            let len = sizes[i];
                            if len < 20 || len > bufs[i].len() {
                                continue;
                            }
                            if tx.send(Bytes::copy_from_slice(&bufs[i][..len])).await.is_err() {
                                return;
                            }
                        }
                    }
                    Ok(_) => {}
                    Err(err) => {
                        tracing::error!(%err, "TUN recv failed");
                        return;
                    }
                }
            }
        });
        Ok((rx, reader))
    }

    pub async fn send(&self, packet: &[u8]) -> Result<()> {
        const ZERO_VNET: [u8; VIRTIO_NET_HDR_LEN] = [0u8; VIRTIO_NET_HDR_LEN];
        let bufs = [IoSlice::new(&ZERO_VNET), IoSlice::new(packet)];
        self.dev
            .send_vectored(&bufs)
            .await
            .context("TUN send failed")?;
        Ok(())
    }
}
