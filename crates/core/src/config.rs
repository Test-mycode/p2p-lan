//! User-facing configuration and validation.

use crate::protocol::{room_id, validate_ip};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::net::{Ipv4Addr, SocketAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::LazyLock;

/// Conservative default that survives IPv4/IPv6, direct paths, and MASQUE
/// outer encapsulation even when the path MTU is only 1280.
pub const DEFAULT_MTU: u16 = 1100;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RoomSpec {
    pub room: String,
    pub password: String,
    pub ip: Option<Ipv4Addr>,
    pub subnet: String,
    pub tun_name: String,
    pub mtu: u16,
    /// Candidate root of the M3 control tree for this room.
    pub tree_root: bool,
    /// Maximum accepted children in this room's control tree.
    #[serde(default = "default_max_tree_children")]
    pub max_tree_children: u32,
    /// Alternate parent/root candidates used as relay observers and failover
    /// backups. They are dialed lazily, not pinned.
    #[serde(default = "default_observer_parents")]
    pub observer_parents: u32,
    /// Join the room as a relay/hole-punch node without creating a TUN.
    #[serde(default)]
    pub relay_only: bool,
    /// Join and allocate an IP now, but leave TUN attachment to a later
    /// explicit command. Android uses this for automatic IPAM.
    #[serde(default)]
    pub defer_tun: bool,
}

fn default_max_tree_children() -> u32 {
    8
}

fn default_observer_parents() -> u32 {
    1
}

#[derive(Clone, Debug)]
pub struct CoreConfig {
    pub room: String,
    pub password: String,
    pub node_name: String,
    pub ip: Option<Ipv4Addr>,
    pub listen: SocketAddr,
    pub peers: Vec<SocketAddr>,
    pub advertise: Option<SocketAddr>,
    pub node_password: Option<String>,
    pub tun_name: String,
    pub mtu: u16,
    pub subnet: String,
    pub max_conn: usize,
    pub gossip_secs: u64,
    /// Link heartbeat interval for known/manually pinned/active peers.
    pub keepalive_secs: u64,
    pub status_json: Option<PathBuf>,
    pub relay_nodes: Vec<SocketAddr>,
    /// Legacy single-room control-tree root flag.
    pub tree_root: bool,
    /// Legacy single-room relay-only mode (no TUN).
    pub relay_only: bool,
    /// Optional multi-room specs. Empty means use the legacy single-room
    /// fields above.
    pub rooms: Vec<RoomSpec>,
}

impl Default for CoreConfig {
    fn default() -> Self {
        Self {
            room: String::new(),
            password: String::new(),
            node_name: default_node_name(),
            ip: None,
            listen: "0.0.0.0:9000".parse().expect("literal"),
            peers: Vec::new(),
            advertise: None,
            node_password: None,
            tun_name: "P2PLAN".to_owned(),
            mtu: DEFAULT_MTU,
            subnet: "10.42.0.0/24".to_owned(),
            max_conn: 8,
            gossip_secs: 5,
            keepalive_secs: 5,
            status_json: None,
            relay_nodes: Vec::new(),
            tree_root: false,
            relay_only: false,
            rooms: Vec::new(),
        }
    }
}

impl CoreConfig {
    /// Effective room list. The legacy single-room fields remain supported by
    /// CLI/GUI callers that do not populate `rooms`.
    pub fn room_specs(&self) -> Vec<RoomSpec> {
        if self.rooms.is_empty() {
            vec![RoomSpec {
                room: self.room.clone(),
                password: self.password.clone(),
                ip: self.ip,
                subnet: self.subnet.clone(),
                tun_name: self.tun_name.clone(),
                mtu: self.mtu,
                tree_root: self.tree_root,
                max_tree_children: default_max_tree_children(),
                observer_parents: default_observer_parents(),
                relay_only: self.relay_only,
                defer_tun: false,
            }]
        } else {
            self.rooms.clone()
        }
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.node_name.trim().is_empty() && self.node_name.chars().count() <= 64,
            "节点名称必须为 1–64 个字符"
        );
        if let Some(node_password) = &self.node_password {
            ensure!(!node_password.trim().is_empty(), "节点密码不能为空字符串");
        }
        ensure!(
            (1..=60).contains(&self.keepalive_secs),
            "链路心跳间隔必须在 1..=60 秒之间"
        );

        let specs = self.room_specs();
        ensure!(!specs.is_empty(), "至少需要一个房间");
        let mut tun_names = std::collections::HashSet::new();
        let mut subnets = std::collections::HashSet::new();
        let mut room_ids = std::collections::HashSet::new();
        for spec in &specs {
            ensure!(
                room_ids.insert(room_id(&spec.room, &spec.password)),
                "房间 {} 与同一密码重复",
                spec.room
            );
            ensure!(!spec.room.is_empty(), "房间号不能为空");
            ensure!(
                (576..=1400).contains(&spec.mtu),
                "MTU 必须在 576..=1400 之间"
            );
            ensure!(
                (1..=64).contains(&spec.max_tree_children),
                "tree child 上限必须在 1..=64 之间"
            );
            ensure!(
                !(spec.relay_only && spec.defer_tun),
                "relay_only 房间不能同时 defer_tun: {}",
                spec.room
            );
            ensure!(
                spec.observer_parents <= 8,
                "observer parent 数必须在 0..=8 之间"
            );
            validate_password(&spec.password)
                .with_context(|| format!("房间 {} 密码无效", spec.room))?;
            let (net, len) = parse_cidr(&spec.subnet)
                .with_context(|| format!("房间 {} 子网无效", spec.room))?;
            if let Some(ip) = spec.ip {
                validate_ip(ip, net, len)?;
            }
            if !spec.relay_only {
                ensure!(
                    tun_names.insert(spec.tun_name.clone()),
                    "房间 TUN 名称重复: {}",
                    spec.tun_name
                );
            }
            ensure!(
                subnets.insert((net, len)),
                "房间 subnet 重复: {}/{}",
                net,
                len
            );
        }
        Ok(())
    }
}

/// Validate one room spec without cross-room uniqueness checks.
pub(crate) fn validate_room_spec(spec: &RoomSpec) -> Result<()> {
    ensure!(!spec.room.is_empty(), "房间号不能为空");
    ensure!(
        (576..=1400).contains(&spec.mtu),
        "MTU 必须在 576..=1400 之间"
    );
    ensure!(
        (1..=64).contains(&spec.max_tree_children),
        "tree child 上限必须在 1..=64 之间"
    );
    ensure!(
        !(spec.relay_only && spec.defer_tun),
        "relay_only 房间不能同时 defer_tun: {}",
        spec.room
    );
    ensure!(
        spec.observer_parents <= 8,
        "observer parent 数必须在 0..=8 之间"
    );
    validate_password(&spec.password)
        .with_context(|| format!("房间 {} 密码无效", spec.room))?;
    let (net, len) = parse_cidr(&spec.subnet)
        .with_context(|| format!("房间 {} 子网无效", spec.room))?;
    if let Some(ip) = spec.ip {
        validate_ip(ip, net, len)?;
    }
    Ok(())
}

/// Default node display name from the OS hostname.
pub fn default_node_name() -> String {
    let raw = std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .unwrap_or_else(|_| "node".to_owned());
    let name = raw.trim();
    if name.is_empty() {
        "node".to_owned()
    } else {
        name.chars().take(64).collect()
    }
}

static PW_LEN: LazyLock<regex::Regex> =
    LazyLock::new(|| regex::Regex::new(r"^[^\s]{8,64}$").expect("password length regex"));
static PW_LOWER: LazyLock<regex::Regex> =
    LazyLock::new(|| regex::Regex::new(r"[a-z]").expect("lower regex"));
static PW_UPPER: LazyLock<regex::Regex> =
    LazyLock::new(|| regex::Regex::new(r"[A-Z]").expect("upper regex"));
static PW_DIGIT: LazyLock<regex::Regex> =
    LazyLock::new(|| regex::Regex::new(r"[0-9]").expect("digit regex"));
static PW_SPECIAL: LazyLock<regex::Regex> =
    LazyLock::new(|| regex::Regex::new(r"[^A-Za-z0-9\s]").expect("special regex"));

/// Password policy enforced by the CLI and GUI.
pub fn validate_password(password: &str) -> Result<()> {
    ensure!(
        PW_LEN.is_match(password),
        "密码必须 8–64 位，且不能包含空白字符"
    );
    ensure!(PW_LOWER.is_match(password), "密码必须包含小写字母");
    ensure!(PW_UPPER.is_match(password), "密码必须包含大写字母");
    ensure!(PW_DIGIT.is_match(password), "密码必须包含数字");
    ensure!(
        PW_SPECIAL.is_match(password),
        "密码必须包含至少一个特殊字符"
    );
    Ok(())
}

pub(crate) fn parse_cidr(s: &str) -> Result<(Ipv4Addr, u8)> {
    let (addr, len) = s
        .split_once('/')
        .with_context(|| format!("subnet {s} must be a.b.c.d/len"))?;
    let net: Ipv4Addr = addr.parse().with_context(|| format!("bad subnet {s}"))?;
    let len: u8 = len.parse().with_context(|| format!("bad prefix {s}"))?;
    ensure!(len <= 32, "subnet prefix must be <= 32");
    let mask = if len == 0 { 0 } else { u32::MAX << (32 - len) };
    Ok((Ipv4Addr::from(u32::from(net) & mask), len))
}

/// Resolve operator-provided `host:port` / `ip:port` endpoints. DNS names may
/// return multiple A/AAAA records; keep every unique address with IPv6 first
/// so a missing IPv6 route can still fall back to IPv4. Seed connectors treat
/// both families as one logical peer once the PeerId is known.
pub fn resolve_endpoints(inputs: &[String]) -> Result<Vec<SocketAddr>> {
    let mut resolved = Vec::new();
    for input in inputs {
        let text = input.trim();
        if text.is_empty() {
            continue;
        }
        let addrs: Vec<SocketAddr> = if let Ok(addr) = text.parse() {
            vec![addr]
        } else {
            let addrs: Vec<SocketAddr> = text
                .to_socket_addrs()
                .with_context(|| format!("解析节点地址失败: {text}"))?
                .collect();
            addrs
        };
        ensure!(!addrs.is_empty(), "节点地址没有解析结果: {text}");
        resolved.extend(addrs);
    }
    resolved.sort_by(|a, b| {
        b.is_ipv6()
            .cmp(&a.is_ipv6())
            .then_with(|| a.cmp(b))
    });
    resolved.dedup();
    Ok(resolved)
}

/// Resolve the single explicit `advertise` endpoint.
///
/// A hostname may return multiple A/AAAA records. Prefer the first IPv4
/// address because the current overlay data plane is IPv4-only; fall back to
/// IPv6 only when no IPv4 record exists.
pub fn resolve_advertise(input: Option<&str>) -> Result<Option<SocketAddr>> {
    let Some(text) = input.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    let addrs = resolve_endpoints(&[text.to_owned()])
        .with_context(|| format!("解析 advertise 地址失败: {text}"))?;
    let addr = addrs
        .iter()
        .copied()
        .find(SocketAddr::is_ipv4)
        .or_else(|| addrs.first().copied())
        .with_context(|| format!("advertise 地址没有解析结果: {text}"))?;
    Ok(Some(addr))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(room: &str, subnet: &str, tun: &str) -> RoomSpec {
        RoomSpec {
            room: room.to_owned(),
            password: "Passw0rd!x".to_owned(),
            ip: None,
            subnet: subnet.to_owned(),
            tun_name: tun.to_owned(),
            mtu: 1100,
            tree_root: false,
            max_tree_children: 8,
            observer_parents: 1,
            relay_only: false,
            defer_tun: false,
        }
    }

    #[test]
    fn resolves_literal_and_hostname_endpoints() {
        let resolved = resolve_endpoints(&[
            "127.0.0.1:9000".to_owned(),
            "127.0.0.1:9000".to_owned(),
            "localhost:9000".to_owned(),
        ])
        .unwrap();
        assert!(!resolved.is_empty());
        assert!(resolved.iter().any(|addr| addr.is_ipv6()));
    }

    #[test]
    fn resolver_keeps_ipv6_and_ipv4_with_ipv6_first() {
        let resolved = resolve_endpoints(&[
            "150.158.17.73:4010".to_owned(),
            "[2402:4e00:c032:8200:4264:8f90:6efa:1]:4010".to_owned(),
        ])
        .unwrap();
        assert_eq!(resolved.len(), 2);
        assert!(resolved[0].is_ipv6());
        assert!(resolved[1].is_ipv4());
    }

    #[test]
    fn resolves_advertise_hostname_and_prefers_ipv4() {
        let addr = resolve_advertise(Some("localhost:4011")).unwrap().unwrap();
        assert!(addr.is_ipv4());
        assert_eq!(addr.port(), 4011);
        assert!(resolve_advertise(None).unwrap().is_none());
        assert!(resolve_advertise(Some("   ")).unwrap().is_none());
    }

    #[test]
    fn rooms_override_legacy_single_room() {
        let mut config = CoreConfig::default();
        config.room = "legacy".to_owned();
        config.password = "Passw0rd!x".to_owned();
        config.rooms = vec![
            spec("a", "10.60.0.0/24", "A"),
            spec("b", "10.61.0.0/24", "B"),
        ];
        config.validate().unwrap();
        let specs = config.room_specs();
        assert_eq!(specs.len(), 2);
        assert_eq!(specs[0].room, "a");
        assert_eq!(specs[1].room, "b");
    }

    #[test]
    fn deferred_tun_room_is_valid() {
        let mut config = CoreConfig::default();
        config.room = "deferred".to_owned();
        config.password = "Passw0rd!x".to_owned();
        let mut room = spec("deferred", "10.70.0.0/24", "ANDROID");
        room.defer_tun = true;
        config.rooms = vec![room];
        config.validate().unwrap();
    }

    #[test]
    fn relay_only_cannot_defer_tun() {
        let mut config = CoreConfig::default();
        config.room = "relay".to_owned();
        config.password = "Passw0rd!x".to_owned();
        let mut room = spec("relay", "10.71.0.0/24", "RELAY");
        room.relay_only = true;
        room.defer_tun = true;
        config.rooms = vec![room];
        assert!(config.validate().is_err());
    }

    #[test]
    fn duplicate_subnet_or_tun_is_rejected() {
        let mut config = CoreConfig::default();
        config.node_password = None;
        config.rooms = vec![
            spec("a", "10.60.0.0/24", "A"),
            spec("b", "10.60.0.0/24", "B"),
        ];
        assert!(config.validate().is_err());
        config.rooms = vec![
            spec("a", "10.60.0.0/24", "A"),
            spec("b", "10.61.0.0/24", "A"),
        ];
        assert!(config.validate().is_err());
    }
}
