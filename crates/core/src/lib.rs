//! p2p-lan core library shared by the CLI and the egui GUI.

mod addrs;
mod command;
mod config;
mod identity;
mod netcfg;
mod node_auth;
mod paths;
mod protocol;
mod registry;
mod relay;
mod room;
mod room_dataplane;
mod room_manager;
mod room_pubsub;
mod runtime;
mod state;
mod status;
mod tree;
#[cfg(target_os = "android")]
mod tun_android;
#[cfg(target_os = "linux")]
mod tun_linux;
#[cfg(windows)]
mod tun_win;

pub use config::{
    CoreConfig, DEFAULT_MTU, RoomSpec, default_node_name, resolve_endpoints, validate_password,
};
pub use runtime::{CoreHandle, run_core, spawn_core};
pub use paths::set_data_dir;
pub use status::{MemberStatus, Phase, RoomStatus, Status, StatusHandle, TreeStatus};

/// Install the VpnService TUN fd before starting the Android core.
#[cfg(target_os = "android")]
pub fn install_android_tun_fd(fd: i32) -> anyhow::Result<()> {
    tun_android::install_fd(fd)
}

/// Drop a pending Android TUN fd that was never adopted by the core.
#[cfg(target_os = "android")]
pub fn clear_android_tun_fd() {
    tun_android::clear_fd();
}
