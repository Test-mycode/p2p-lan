//! Platform-provided writable data directory.
//!
//! Android cannot write relative to the process CWD, so its activity passes
//! the private app directory before starting the core.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

static DATA_DIR: OnceLock<PathBuf> = OnceLock::new();

/// Set the directory used for identity and per-room state.
pub fn set_data_dir(path: PathBuf) {
    let _ = DATA_DIR.set(path);
}

pub(crate) fn data_dir() -> Option<&'static Path> {
    DATA_DIR.get().map(PathBuf::as_path)
}
