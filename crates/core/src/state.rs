//! Small per-room runtime state that should survive node restarts.

use std::net::Ipv4Addr;
use std::path::PathBuf;

fn base_dir() -> PathBuf {
    if let Some(dir) = crate::paths::data_dir() {
        return dir.to_path_buf();
    }
    if cfg!(windows) {
        std::env::var_os("APPDATA")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."))
    } else {
        std::env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .or_else(|| {
                std::env::var_os("HOME")
                    .map(PathBuf::from)
                    .map(|home| home.join(".config"))
            })
            .unwrap_or_else(|| PathBuf::from("."))
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn last_ip_path(room: &[u8; 32], peer: &[u8; 32]) -> PathBuf {
    base_dir()
        .join("p2p-lan")
        .join("last-ip")
        .join(format!("{}-{}.ip", hex(room), hex(peer)))
}

/// Last accepted IP for this identity in this password-bound room.
pub(crate) fn load_last_ip(room: &[u8; 32], peer: &[u8; 32]) -> Option<Ipv4Addr> {
    let text = std::fs::read_to_string(last_ip_path(room, peer)).ok()?;
    text.trim().parse().ok()
}

/// Best-effort persistence; failure only costs a fresh auto candidate next time.
pub(crate) fn save_last_ip(room: &[u8; 32], peer: &[u8; 32], ip: Ipv4Addr) {
    let path = last_ip_path(room, peer);
    if let Some(parent) = path.parent()
        && let Err(err) = std::fs::create_dir_all(parent)
    {
        tracing::debug!(%err, path = %path.display(), "create last-ip dir failed");
        return;
    }
    let tmp = path.with_extension("ip.tmp");
    if let Err(err) = std::fs::write(&tmp, format!("{ip}\n")) {
        tracing::debug!(%err, path = %tmp.display(), "write last-ip failed");
        return;
    }
    let _ = std::fs::remove_file(&path);
    if let Err(err) = std::fs::rename(&tmp, &path) {
        tracing::debug!(%err, path = %path.display(), "rename last-ip failed");
    }
}
