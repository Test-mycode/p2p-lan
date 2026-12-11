//! p2p-lan core library shared by the CLI and the egui GUI.

mod addrs;
mod app_relay;
mod command;
mod config;
mod identity;
mod netcfg;
mod netinfo;
mod node_auth;
mod paths;
mod protocol;
mod registry;
mod relay_pool;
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

pub use protocol::{room_hex, room_id};
pub use config::{
    CoreConfig, DEFAULT_MTU, RoomSpec, default_node_name, resolve_advertise, resolve_endpoints,
    validate_password,
};
pub use runtime::{CoreHandle, run_core, spawn_core};
pub use paths::set_data_dir;
pub use status::{MemberStatus, Phase, RoomStatus, Status, StatusHandle, TreeStatus};

#[cfg(any(windows, target_os = "linux", target_os = "android"))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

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
