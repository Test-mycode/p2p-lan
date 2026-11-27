//! p2p-lan core library shared by the CLI and the egui GUI.

mod addrs;
mod command;
mod config;
mod identity;
mod netcfg;
mod node_auth;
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
#[cfg(target_os = "linux")]
mod tun_linux;
#[cfg(windows)]
mod tun_win;

pub use config::{
    CoreConfig, DEFAULT_MTU, RoomSpec, default_node_name, resolve_endpoints, validate_password,
};
pub use runtime::{CoreHandle, run_core, spawn_core};
pub use status::{MemberStatus, Phase, RoomStatus, Status, StatusHandle, TreeStatus};
