//! Shared UI/CLI status snapshot.

use serde::Serialize;
use std::net::Ipv4Addr;
use std::sync::{Arc, RwLock};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub enum Phase {
    #[default]
    Idle,
    Joining,
    Online,
    Reconnecting,
    Stopped,
    Error,
}

impl Phase {
    pub fn label(self) -> &'static str {
        match self {
            Self::Idle => "空闲",
            Self::Joining => "加入中",
            Self::Online => "在线",
            Self::Reconnecting => "重连中",
            Self::Stopped => "已停止",
            Self::Error => "错误",
        }
    }
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct MemberStatus {
    pub peer: String,
    pub name: String,
    pub ip: String,
    pub addrs: Vec<String>,
    pub connected: bool,
    /// An actual transport path uses relay/MASQUE, not merely a control-tree
    /// route that could be used later.
    pub relayed: bool,
    /// The control tree computes a next hop, but no data transport exists.
    pub tree_routed: bool,
    /// A lazy dial is currently in flight for this peer.
    pub dialing: bool,
    pub kept: bool,
    pub method: Option<String>,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct TreeStatus {
    pub root: Option<String>,
    pub root_epoch: u64,
    pub parent: Option<String>,
    pub depth: u32,
    pub path: Vec<String>,
    pub children: Vec<String>,
    pub max_children: u32,
    pub backups: Vec<String>,
    pub known_adverts: Vec<String>,
    pub roots: Vec<String>,
    pub reparents: u64,
    pub probe_timeouts: u64,
    pub promotions: u64,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct RoomStatus {
    pub room: String,
    pub room_id: String,
    pub assigned: Option<Ipv4Addr>,
    pub tun_attached: bool,
    pub connections: usize,
    pub members: Vec<MemberStatus>,
    pub tree: TreeStatus,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct Status {
    pub phase: Phase,
    pub assigned: Option<Ipv4Addr>,
    pub connections: usize,
    pub members: Vec<MemberStatus>,
    pub tun_attached: bool,
    pub last_error: Option<String>,
    pub listen_addr: Option<String>,
    pub advertise_addr: Option<String>,
    pub derived_addr: Option<String>,
    /// IPv4 addresses of physical, up interfaces, paired with the local port.
    pub physical_addrs: Vec<String>,
    pub observed_addrs: Vec<String>,
    pub rooms: Vec<RoomStatus>,
}

pub type StatusHandle = Arc<RwLock<Status>>;

pub(crate) fn set_phase(status: &StatusHandle, phase: Phase) {
    if let Ok(mut s) = status.write() {
        s.phase = phase;
    }
}

pub(crate) fn set_error(status: &StatusHandle, error: impl Into<String>) {
    if let Ok(mut s) = status.write() {
        s.phase = Phase::Error;
        s.last_error = Some(error.into());
    }
}

pub(crate) fn clear_error(status: &StatusHandle) {
    if let Ok(mut s) = status.write() {
        s.last_error = None;
    }
}
