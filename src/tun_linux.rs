//! Linux x64 TUN backend: tun-rs on `/dev/net/tun`.

use anyhow::{Context, Result};
use std::net::Ipv4Addr;
use std::sync::Arc;
use tokio::sync::mpsc;

pub struct LinuxTun {
    pub name: String,
    dev: Arc<tun_rs::AsyncDevice>,
}

impl LinuxTun {
    pub fn open(name: &str, ip: Ipv4Addr, mtu: u16) -> Result<Self> {
        let dev = tun_rs::DeviceBuilder::new()
            .name(name)
            .mtu(mtu)
            .ipv4(ip, 32, None)
            .build_async()
            .context("create TUN failed (run as root or grant CAP_NET_ADMIN)")?;
        let actual = dev.name().context("read TUN interface name")?;
        Ok(Self {
            name: actual,
            dev: Arc::new(dev),
        })
    }

    pub fn spawn_reader(&self) -> Result<mpsc::Receiver<Vec<u8>>> {
        let (tx, rx) = mpsc::channel(1024);
        let dev = Arc::clone(&self.dev);
        tokio::spawn(async move {
            let mut buf = vec![0u8; 65_536];
            loop {
                match dev.recv(&mut buf).await {
                    Ok(n) => {
                        if tx.send(buf[..n].to_vec()).await.is_err() {
                            return;
                        }
                    }
                    Err(err) => {
                        tracing::error!(%err, "TUN recv failed");
                        return;
                    }
                }
            }
        });
        Ok(rx)
    }

    pub async fn send(&self, packet: &[u8]) -> Result<()> {
        self.dev.send(packet).await.context("TUN send failed")?;
        Ok(())
    }
}
