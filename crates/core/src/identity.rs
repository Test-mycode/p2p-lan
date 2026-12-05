//! Persistent ML-DSA identity for the gossip transport and room member ID.

use anyhow::{Context, Result};
use saorsa_gossip::identity::MlDsaKeyPair;
use std::path::PathBuf;

pub(crate) fn load_or_generate() -> Result<MlDsaKeyPair> {
    let path = identity_path();
    if let Ok(bytes) = std::fs::read(&path) {
        match MlDsaKeyPair::from_bytes(&bytes) {
            Ok(key) => {
                tracing::info!(path = %path.display(), peer = %key.peer_id(), "loaded identity");
                return Ok(key);
            }
            Err(err) => tracing::warn!(
                path = %path.display(),
                %err,
                "invalid identity file; generating a new one"
            ),
        }
    }
    let key = MlDsaKeyPair::generate().context("generate ML-DSA identity")?;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("create identity dir {}", parent.display()))?;
    }
    let bytes = key.to_bytes().context("serialize identity")?;
    let tmp = path.with_extension("bin.tmp");
    std::fs::write(&tmp, &bytes).with_context(|| format!("write identity temp {}", tmp.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
    }
    let _ = std::fs::remove_file(&path);
    std::fs::rename(&tmp, &path).with_context(|| format!("replace identity {}", path.display()))?;
    tracing::info!(path = %path.display(), peer = %key.peer_id(), "generated identity");
    Ok(key)
}

fn identity_path() -> PathBuf {
    if let Some(dir) = crate::paths::data_dir() {
        return dir.join("p2p-lan").join("identity.bin");
    }
    let base = if cfg!(windows) {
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
    };
    base.join("p2p-lan").join("identity.bin")
}
