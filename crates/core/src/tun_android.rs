//! Android TUN backend: adopt the file descriptor established by VpnService.
//!
//! VpnService owns address/route/MTU configuration. Android therefore hands
//! the raw TUN descriptor to Rust after `Builder::establish()` and Rust only
//! performs packet I/O on it.

use anyhow::{Context, Result, bail};
use std::net::Ipv4Addr;
use std::os::fd::{FromRawFd, OwnedFd};
use std::sync::{Arc, Mutex};
use bytes::Bytes;
use tokio::sync::mpsc;

/// One TUN descriptor is installed by the Android shell before `spawn_core`.
/// This MVP supports one Android room, matching one VpnService interface.
static PENDING_FD: Mutex<Option<i32>> = Mutex::new(None);

pub fn install_fd(fd: i32) -> Result<()> {
    if fd < 0 {
        bail!("invalid Android TUN fd: {fd}");
    }
    let mut slot = PENDING_FD.lock().expect("android tun fd lock poisoned");
    if slot.is_some() {
        drop(unsafe { OwnedFd::from_raw_fd(fd) });
        bail!("an Android TUN fd is already pending");
    }
    *slot = Some(fd);
    Ok(())
}

pub fn clear_fd() {
    if let Some(fd) = PENDING_FD
        .lock()
        .expect("android tun fd lock poisoned")
        .take()
    {
        // SAFETY: the descriptor was detached by VpnService and never adopted
        // by the TUN backend, so closing it releases the pending interface.
        drop(unsafe { OwnedFd::from_raw_fd(fd) });
    }
}

fn take_fd() -> Result<i32> {
    PENDING_FD
        .lock()
        .expect("android tun fd lock poisoned")
        .take()
        .context("no Android TUN fd installed; call VpnService before starting core")
}

pub struct AndroidTun {
    pub name: String,
    dev: Arc<tun_rs::AsyncDevice>,
}

impl AndroidTun {
    pub fn open(_name: &str, _ip: Ipv4Addr, _mtu: u16) -> Result<Self> {
        let fd = take_fd()?;
        // SAFETY: VpnService detached this descriptor from its
        // ParcelFileDescriptor and transferred ownership to the native core.
        let dev = unsafe { tun_rs::AsyncDevice::from_fd(fd) }
            .context("adopt Android VpnService fd as TUN")?;
        Ok(Self {
            name: "android".to_owned(),
            dev: Arc::new(dev),
        })
    }

    pub fn spawn_reader(&self) -> Result<(mpsc::Receiver<Bytes>, tokio::task::JoinHandle<()>)> {
        let (tx, rx) = mpsc::channel(1024);
        let dev = Arc::clone(&self.dev);
        let reader = tokio::spawn(async move {
            let mut buf = vec![0u8; 65_536];
            loop {
                match dev.recv(&mut buf).await {
                    Ok(n) => {
                        if tx.send(Bytes::copy_from_slice(&buf[..n])).await.is_err() {
                            return;
                        }
                    }
                    Err(err) => {
                        tracing::error!(%err, "Android TUN recv failed");
                        return;
                    }
                }
            }
        });
        Ok((rx, reader))
    }

    pub async fn send(&self, packet: &[u8]) -> Result<()> {
        self.dev.send(packet).await.context("Android TUN send failed")?;
        Ok(())
    }
}
