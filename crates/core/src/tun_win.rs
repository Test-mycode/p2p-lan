//! Windows x64 TUN backend: tun-rs + embedded official `wintun.dll`.
//!
//! The DLL is not linked at load time; `tun-rs` loads it at runtime by path.
//! So the deliverable can be a single exe: extract the embedded signed DLL to
//! `%LOCALAPPDATA%` on first use, then pass the path to `DeviceBuilder`.

use anyhow::{Context, Result};
use std::path::PathBuf;
use std::sync::Arc;
use bytes::Bytes;
use tokio::sync::mpsc;

/// Official WireGuard Wintun 0.14.1 amd64, SHA256 e5da8447…afce.
const WINTUN_DLL: &[u8] = include_bytes!("../assets/wintun.dll");

pub struct WintunTun {
    pub name: String,
    dev: Arc<tun_rs::AsyncDevice>,
}

impl WintunTun {
    pub fn open(name: &str, ip: std::net::Ipv4Addr, mtu: u16) -> Result<Self> {
        let dll = ensure_extracted()?;
        let create_mtu = mtu.max(1280); // Wintun rejects a too-small MTU at creation
        let dev = tun_rs::DeviceBuilder::new()
            .name(name)
            .mtu(create_mtu)
            .ipv4(ip, 32, None)
            .wintun_file(dll.to_string_lossy().into_owned())
            .build_async()
            .context("create TUN failed (run as Administrator)")?;
        if mtu < create_mtu {
            dev.set_mtu(mtu).context("lower TUN MTU after creation")?;
        }
        let actual = dev.name().context("read TUN interface name")?;
        let iface = actual.clone();
        // Opt-in only: the replay itself is valid, but on this Windows build it
        // invalidates WFP connection state (inbound replies are dropped). Keep the
        // tested no-replay path as the default until that is root-caused.
        if std::env::var_os("P2P_WIN_REAPPLY").is_some() {
            std::thread::sleep(std::time::Duration::from_secs(3));
            crate::netcfg::reapply_address(&iface, ip);
        }
        Ok(Self {
            name: actual,
            dev: Arc::new(dev),
        })
    }

    /// Spawn an async reader; returns raw IPv4 packets as owned byte vectors.
    pub fn spawn_reader(&self) -> Result<(mpsc::Receiver<Bytes>, tokio::task::JoinHandle<()>)> {
        let (tx, rx) = mpsc::channel(1024);
        let dev = Arc::clone(&self.dev);
        let reader = tokio::spawn(async move {
            let mut buf = vec![0u8; 65_536];
            loop {
                match dev.recv(&mut buf).await {
                    Ok(n) => {
                        if tx.send(Bytes::copy_from_slice(&buf[..n])).await.is_err() {
                            return; // consumer gone
                        }
                    }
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
        self.dev.send(packet).await.context("TUN send failed")?;
        Ok(())
    }
}

fn ensure_extracted() -> Result<PathBuf> {
    let base = std::env::var_os("LOCALAPPDATA").context("LOCALAPPDATA is not set")?;
    let dir = PathBuf::from(base)
        .join("p2p-lan")
        .join("wintun")
        .join("x64");
    std::fs::create_dir_all(&dir).context("create wintun dir")?;
    let path = dir.join("wintun.dll");

    if let Ok(existing) = std::fs::read(&path) {
        if existing.as_slice() == WINTUN_DLL {
            return Ok(path);
        }
    }

    let tmp = dir.join("wintun.dll.tmp");
    std::fs::write(&tmp, WINTUN_DLL).context("write wintun.dll.tmp")?;
    // Windows rename does not replace an existing file; remove the stale copy first.
    let _ = std::fs::remove_file(&path);
    std::fs::rename(&tmp, &path).context("move wintun.dll into place")?;
    tracing::info!(path = %path.display(), bytes = WINTUN_DLL.len(), "wintun.dll extracted");
    Ok(path)
}
