//! Minimal Android egui surface.
//!
//! Two-phase startup:
//! 1. Join the room with `defer_tun`; the core receives an automatic IP.
//! 2. Establish VpnService with that IP/subnet, then attach its fd to the
//!    running room through `CoreHandle::attach_tun`.

use crate::{
    CoreConfig, CoreHandle, MemberStatus, Phase, RoomSpec, Status, attach_tun, clear_logs, clear_tun_fd,
    default_node_name, log_lines, resolve_endpoints, start,
};
use crate::platform::VpnBridge;
use anyhow::{Context, Result, bail};
use eframe::egui;
use serde::{Deserialize, Serialize};
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq, Eq, Default)]
enum Tab {
    #[default]
    Input,
    Online,
    Logs,
}

pub struct AndroidAppUi {
    config_path: Option<PathBuf>,
    bridge: Option<VpnBridge>,
    bridge_error: Option<String>,
    core: Option<CoreHandle>,
    room_name: Option<String>,
    room_net: Option<(Ipv4Addr, u8)>,
    room_mtu: u16,
    vpn_requested: bool,
    attach_sent: bool,
    attached: bool,
    last_poll: Option<Instant>,
    tab: Tab,
    room: String,
    password: String,
    known: String,
    node_name: String,
    node_password: String,
    advertise: String,
    relay_nodes: String,
    tree_root: bool,
    keepalive_secs: u64,
    local_ip: String,
    subnet: String,
    mtu: u16,
    error: Option<String>,
    notice: String,
}

impl AndroidAppUi {
    pub fn new(
        cc: &eframe::CreationContext<'_>,
        bridge: Result<VpnBridge>,
        config_path: Option<PathBuf>,
    ) -> Self {
        install_android_fonts(&cc.egui_ctx);
        let bridge_error = bridge.as_ref().err().map(|err| format!("{err:#}"));
        let device_name = bridge
            .as_ref()
            .ok()
            .and_then(|bridge| bridge.device_name().ok())
            .filter(|name| !name.trim().is_empty())
            .unwrap_or_else(default_node_name);
        let saved = config_path.as_deref().and_then(load_fields);
        let node_name = saved
            .as_ref()
            .map(|saved| saved.node_name.trim())
            .filter(|name| !name.is_empty())
            .map(str::to_owned)
            .unwrap_or(device_name);
        let room = saved.as_ref().map(|saved| saved.room.clone()).unwrap_or_default();
        let password = saved.as_ref().map(|saved| saved.password.clone()).unwrap_or_default();
        let known = saved.as_ref().map(|saved| saved.known.clone()).unwrap_or_default();
        let node_password = saved
            .as_ref()
            .map(|saved| saved.node_password.clone())
            .unwrap_or_default();
        let advertise = saved
            .as_ref()
            .map(|saved| saved.advertise.clone())
            .unwrap_or_default();
        let relay_nodes = saved
            .as_ref()
            .map(|saved| saved.relay_nodes.clone())
            .unwrap_or_default();
        let tree_root = saved.as_ref().is_some_and(|saved| saved.tree_root);
        let keepalive_secs = saved
            .as_ref()
            .and_then(|saved| (saved.keepalive_secs != 0).then_some(saved.keepalive_secs))
            .unwrap_or(5);
        let local_ip = saved
            .as_ref()
            .map(|saved| saved.local_ip.clone())
            .unwrap_or_default();
        let subnet = saved
            .as_ref()
            .map(|saved| saved.subnet.trim().to_owned())
            .filter(|subnet| !subnet.is_empty())
            .unwrap_or_else(|| "10.42.0.0/24".to_owned());
        let mtu = saved
            .as_ref()
            .and_then(|saved| (saved.mtu != 0).then_some(saved.mtu))
            .unwrap_or(p2p_lan::DEFAULT_MTU);
        Self {
            config_path,
            bridge: bridge.ok(),
            bridge_error,
            core: None,
            room_name: None,
            room_net: None,
            room_mtu: p2p_lan::DEFAULT_MTU,
            vpn_requested: false,
            attach_sent: false,
            attached: false,
            last_poll: None,
            tab: Tab::Input,
            room,
            password,
            known,
            node_name,
            node_password,
            advertise,
            relay_nodes,
            tree_root,
            keepalive_secs,
            local_ip,
            subnet,
            mtu,
            error: None,
            notice: "虚拟 IP 留空表示自动 IPAM；核心先加入房间，再建立 VpnService。".to_owned(),
        }
    }

    fn save_fields(&self) {
        let Some(path) = self.config_path.as_deref() else {
            return;
        };
        let saved = SavedFields {
            node_name: self.node_name.clone(),
            room: self.room.clone(),
            password: self.password.clone(),
            known: self.known.clone(),
            node_password: self.node_password.clone(),
            advertise: self.advertise.clone(),
            relay_nodes: self.relay_nodes.clone(),
            tree_root: self.tree_root,
            keepalive_secs: self.keepalive_secs,
            local_ip: self.local_ip.clone(),
            subnet: self.subnet.clone(),
            mtu: self.mtu,
        };
        if let Err(err) = write_fields(path, &saved) {
            tracing::warn!(%err, path = %path.display(), "save Android UI fields failed");
        }
    }

    fn build_config(&self) -> Result<(CoreConfig, Ipv4Addr, u8, u16)> {
        let ip = if self.local_ip.trim().is_empty() {
            None
        } else {
            Some(
                self.local_ip
                    .trim()
                    .parse::<Ipv4Addr>()
                    .with_context(|| format!("本机虚拟 IP 无效: {}", self.local_ip))?,
            )
        };
        let (net, prefix) = parse_subnet(&self.subnet)?;
        if let Some(ip) = ip
            && (u32::from(ip) & prefix_mask(prefix)) != u32::from(net)
        {
            bail!("本机虚拟 IP {} 不在子网 {}/{} 内", ip, net, prefix);
        }
        let peers = resolve_endpoints(&split_endpoints(&self.known))?;
        let relay_nodes = resolve_endpoints(&split_endpoints(&self.relay_nodes))?;
        let node_password = {
            let value = self.node_password.trim();
            (!value.is_empty()).then(|| value.to_owned())
        };
        let advertise = {
            let value = self.advertise.trim();
            if value.is_empty() {
                None
            } else {
                Some(
                    value
                        .parse::<SocketAddr>()
                        .with_context(|| format!("advertise 地址无效: {value}"))?,
                )
            }
        };
        let room = self.room.trim().to_owned();
        let spec = RoomSpec {
            room: room.clone(),
            password: self.password.clone(),
            ip,
            subnet: format!("{net}/{prefix}"),
            tun_name: "android".to_owned(),
            mtu: self.mtu,
            tree_root: self.tree_root,
            max_tree_children: 8,
            observer_parents: 1,
            relay_only: false,
            // The TUN cannot exist until IPAM has assigned an address.
            defer_tun: true,
        };
        let config = CoreConfig {
            room: room.clone(),
            password: self.password.clone(),
            node_name: self.node_name.trim().to_owned(),
            ip,
            peers,
            node_password,
            advertise,
            relay_nodes,
            keepalive_secs: self.keepalive_secs,
            tree_root: self.tree_root,
            tun_name: "android".to_owned(),
            mtu: self.mtu,
            subnet: format!("{net}/{prefix}"),
            rooms: vec![spec],
            ..Default::default()
        };
        config.validate()?;
        Ok((config, net, prefix, self.mtu))
    }

    fn connect(&mut self) {
        self.save_fields();
        self.error = None;
        let Some(_) = &self.bridge else {
            self.error = Some(
                self.bridge_error
                    .clone()
                    .unwrap_or_else(|| "JNI 桥接未初始化".to_owned()),
            );
            return;
        };
        let (config, net, prefix, mtu) = match self.build_config() {
            Ok(value) => value,
            Err(err) => {
                self.error = Some(format!("{err:#}"));
                return;
            }
        };
        let room = config.room.clone();
        let core = match start(config) {
            Ok(core) => core,
            Err(err) => {
                self.error = Some(format!("启动核心失败: {err:#}"));
                return;
            }
        };
        self.core = Some(core);
        self.room_name = Some(room);
        self.room_net = Some((net, prefix));
        self.room_mtu = mtu;
        self.vpn_requested = false;
        self.attach_sent = false;
        self.attached = false;
        self.last_poll = None;
        self.notice = "控制面加入中，等待自动分配虚拟 IP…".to_owned();
    }

    fn poll(&mut self) {
        if self.core.as_ref().is_some_and(|core| !core.is_running()) {
            let final_error = self
                .core
                .as_ref()
                .and_then(|core| core.status.read().ok().and_then(|status| status.last_error.clone()));
            self.stop();
            self.error = final_error.or_else(|| Some("核心已退出".to_owned()));
            return;
        }
        let Some(core) = &self.core else {
            return;
        };
        let status = match core.status.read() {
            Ok(status) => status.clone(),
            Err(_) => return,
        };
        let Some(room) = self.room_name.as_deref() else {
            return;
        };
        let room_status = status.rooms.iter().find(|r| r.room == room);
        let assigned = room_status
            .and_then(|r| r.assigned)
            .or(status.assigned);
        let tun_attached = room_status
            .map(|r| r.tun_attached)
            .unwrap_or(status.tun_attached);
        if tun_attached && !self.attached {
            self.notice = "TUN 已附加，数据面可用".to_owned();
        }
        self.attached |= tun_attached;
        if self.attached {
            let revoked = self
                .bridge
                .as_ref()
                .and_then(|bridge| bridge.last_error().ok().flatten());
            if let Some(err) = revoked {
                self.error = Some(err);
                self.stop();
            }
            return;
        }
        if let Some(err) = &status.last_error
            && self.attach_sent
        {
            self.error = Some(err.clone());
            clear_tun_fd();
            return;
        }

        if !self.vpn_requested {
            let Some(ip) = assigned else {
                return;
            };
            let Some((net, prefix)) = self.room_net else {
                return;
            };
            let Some(bridge) = &self.bridge else {
                return;
            };
            if let Err(err) =
                bridge.start_consent(&ip.to_string(), &net.to_string(), prefix, self.room_mtu)
            {
                self.error = Some(format!("启动 VPN 授权失败: {err:#}"));
                return;
            }
            self.vpn_requested = true;
            self.notice = format!("已分配 {ip}，等待 VpnService 授权…");
            return;
        }

        if self
            .last_poll
            .is_some_and(|last| last.elapsed() < Duration::from_millis(250))
        {
            return;
        }
        self.last_poll = Some(Instant::now());
        let fd = {
            let Some(bridge) = &self.bridge else {
                return;
            };
            match bridge.poll_fd() {
                Ok(fd) => fd,
                Err(err) => {
                    self.error = Some(format!("读取 VPN 状态失败: {err:#}"));
                    return;
                }
            }
        };
        match fd {
            fd if fd >= 0 => {
                if self.attach_sent {
                    return;
                }
                let Some(room) = self.room_name.clone() else {
                    return;
                };
                let Some(core) = &self.core else {
                    return;
                };
                match attach_tun(core, &room, &self.password, fd) {
                    Ok(()) => {
                        self.attach_sent = true;
                        self.notice = "已安装 TUN fd，等待核心附加…".to_owned();
                    }
                    Err(err) => {
                        self.error = Some(format!("附加 TUN 失败: {err:#}"));
                        clear_tun_fd();
                    }
                }
            }
            -2 => {
                self.error = Some("VPN 授权被拒绝".to_owned());
                self.stop();
            }
            -3 => {
                self.error = self
                    .bridge
                    .as_ref()
                    .and_then(|bridge| bridge.last_error().ok().flatten())
                    .or_else(|| Some("VpnService 建立失败".to_owned()));
                self.stop();
            }
            _ => {}
        }
    }

    fn stop(&mut self) {
        self.save_fields();
        self.vpn_requested = false;
        self.attach_sent = false;
        self.attached = false;
        self.room_name = None;
        self.room_net = None;
        if let Some(mut core) = self.core.take() {
            core.stop();
        }
        clear_tun_fd();
        self.notice = "已停止".to_owned();
        if let Some(bridge) = &self.bridge
            && let Err(err) = bridge.stop()
        {
            tracing::warn!(%err, "stop VpnService failed");
        }
    }

    fn current_status(&self) -> Option<Status> {
        self.core
            .as_ref()
            .and_then(|core| core.status.read().ok().map(|status| status.clone()))
    }

    fn tab_input(&mut self, ui: &mut egui::Ui, fields_changed: &mut bool) {
        let status = self.current_status();
        egui::ScrollArea::vertical().show(ui, |ui| {
            ui.heading("信息输入");
            ui.label("先加入房间取得虚拟 IP，再建立 VpnService。虚拟 IP 留空表示自动 IPAM。");
            ui.add_space(8.0);
            egui::Grid::new("android_input_grid")
                .num_columns(2)
                .spacing([10.0, 6.0])
                .show(ui, |ui| {
                    ui.label("节点名");
                    *fields_changed |= ui.text_edit_singleline(&mut self.node_name).changed();
                    ui.end_row();

                    ui.label("房间号");
                    *fields_changed |= ui.text_edit_singleline(&mut self.room).changed();
                    ui.end_row();

                    ui.label("房间密码");
                    *fields_changed |= ui
                        .add(egui::TextEdit::singleline(&mut self.password).password(true))
                        .changed();
                    ui.end_row();

                    ui.label("已知节点");
                    *fields_changed |= ui
                        .add(
                            egui::TextEdit::multiline(&mut self.known)
                                .desired_rows(2)
                                .hint_text("host:port，每行一个或逗号/空格分隔"),
                        )
                        .changed();
                    ui.end_row();

                    ui.label("节点密码");
                    *fields_changed |= ui
                        .add(
                            egui::TextEdit::singleline(&mut self.node_password)
                                .password(true)
                                .hint_text("公网节点要求准入时填写"),
                        )
                        .changed();
                    ui.end_row();

                    ui.label("advertise");
                    *fields_changed |= ui
                        .add(
                            egui::TextEdit::singleline(&mut self.advertise)
                                .hint_text("仅真实 UDP 端口转发时填写"),
                        )
                        .changed();
                    ui.end_row();

                    ui.label("控制树 root");
                    *fields_changed |= ui
                        .checkbox(&mut self.tree_root, "作为 M3 控制树 root 候选")
                        .changed();
                    ui.end_row();

                    ui.label("relay 节点");
                    *fields_changed |= ui
                        .add(
                            egui::TextEdit::singleline(&mut self.relay_nodes)
                                .hint_text("host:port，可选"),
                        )
                        .changed();
                    ui.end_row();

                    ui.label("虚拟 IP（空=自动）");
                    *fields_changed |= ui.text_edit_singleline(&mut self.local_ip).changed();
                    ui.end_row();

                    ui.label("子网");
                    *fields_changed |= ui.text_edit_singleline(&mut self.subnet).changed();
                    ui.end_row();

                    ui.label("MTU");
                    *fields_changed |= ui
                        .add(egui::DragValue::new(&mut self.mtu).range(576..=1400))
                        .changed();
                    ui.end_row();

                    ui.label("链路心跳(秒)");
                    *fields_changed |= ui
                        .add(egui::DragValue::new(&mut self.keepalive_secs).range(1..=60))
                        .changed();
                    ui.end_row();
                });

            ui.add_space(8.0);
            ui.horizontal(|ui| {
                if ui
                    .add_enabled(self.core.is_none(), egui::Button::new("连接"))
                    .clicked()
                {
                    self.connect();
                }
                if ui
                    .add_enabled(self.core.is_some(), egui::Button::new("停止"))
                    .clicked()
                {
                    self.stop();
                }
            });
            ui.add_space(8.0);
            if let Some(error) = &self.error {
                ui.colored_label(egui::Color32::from_rgb(200, 60, 60), error);
            }
            ui.label(&self.notice);
            if let Some(bridge_error) = &self.bridge_error {
                ui.colored_label(egui::Color32::from_rgb(200, 60, 60), bridge_error);
            }
            if let Some(status) = &status {
                ui.separator();
                ui.strong("运行状态");
                show_status_summary(ui, status);
            }
        });
    }

    fn tab_online(&mut self, ui: &mut egui::Ui) {
        let Some(status) = self.current_status() else {
            ui.heading("在线列表");
            ui.label("核心未启动。请先在“信息输入”页连接。");
            return;
        };
        egui::ScrollArea::both().show(ui, |ui| {
            ui.heading("在线列表");
            show_status_summary(ui, &status);
            for room in &status.rooms {
                ui.separator();
                show_room_summary(ui, room);
            }
            ui.separator();
            ui.strong(format!("成员 ({})", status.members.len()));
            if status.members.is_empty() {
                ui.label("暂无成员；等待 roster/心跳。");
                return;
            }
            let Some(core) = &self.core else {
                return;
            };
            egui::Grid::new("android_members_grid")
                .striped(true)
                .num_columns(7)
                .spacing([10.0, 4.0])
                .show(ui, |ui| {
                    ui.strong("操作");
                    ui.strong("名称");
                    ui.strong("IP");
                    ui.strong("状态");
                    ui.strong("路径");
                    ui.strong("Peer");
                    ui.strong("地址");
                    ui.end_row();

                    for member in &status.members {
                        let is_self = status
                            .assigned
                            .map(|ip| ip.to_string())
                            .as_deref()
                            == Some(member.ip.as_str());
                        let (state, color) = member_state(member, is_self);
                        if is_self {
                            ui.label("-");
                        } else if member.kept {
                            if ui.button("断开").clicked() {
                                core.disconnect_peer(&member.peer);
                            }
                        } else if member.connected {
                            if ui.button("保持").clicked() {
                                core.connect_peer(&member.peer);
                            }
                        } else if member.dialing {
                            ui.add_enabled(false, egui::Button::new("连接中"));
                        } else if ui.button("连接").clicked() {
                            core.connect_peer(&member.peer);
                        }

                        ui.monospace(&member.name).on_hover_text(&member.name);
                        ui.monospace(&member.ip);
                        ui.colored_label(color, state);
                        ui.monospace(member_path(member));
                        ui.monospace(short_peer(&member.peer))
                            .on_hover_text(&member.peer);
                        if member.addrs.is_empty() {
                            ui.monospace("-");
                        } else {
                            ui.monospace(member.addrs.join("\n"));
                        }
                        ui.end_row();
                    }
                });
        });
    }

    fn tab_logs(&mut self, ui: &mut egui::Ui) {
        let lines = log_lines();
        ui.horizontal(|ui| {
            ui.heading("日志");
            ui.label(format!("{} 行（最近 1000 行）", lines.len()));
            if ui.button("清空").clicked() {
                clear_logs();
            }
        });
        ui.label("包含核心 tracing 输出；仅保存在内存中。");
        ui.separator();
        if lines.is_empty() {
            ui.label("暂无日志。");
            return;
        }
        egui::ScrollArea::vertical()
            .stick_to_bottom(true)
            .show(ui, |ui| {
                for line in &lines {
                    ui.monospace(line);
                }
            });
    }
}

fn short_peer(peer: &str) -> &str {
    if peer.len() > 16 { &peer[..16] } else { peer }
}

fn member_path(member: &MemberStatus) -> &'static str {
    if let Some(method) = member.method.as_deref() {
        let lower = method.to_ascii_lowercase();
        if lower.contains("relay") {
            "中继"
        } else if method.eq_ignore_ascii_case("inbound") {
            "入站"
        } else if method.starts_with("Direct") {
            "直连"
        } else if lower.contains("holepunch") {
            "打洞"
        } else {
            "其他"
        }
    } else if member.tree_routed {
        "待建链"
    } else {
        "-"
    }
}

fn member_state(member: &MemberStatus, is_self: bool) -> (&'static str, egui::Color32) {
    if is_self {
        ("self", egui::Color32::GRAY)
    } else if member.kept && member.connected && member.relayed {
        ("中继保持", egui::Color32::YELLOW)
    } else if member.kept && member.connected {
        ("保持中", egui::Color32::from_rgb(60, 160, 80))
    } else if member.connected {
        ("临时连接", egui::Color32::LIGHT_BLUE)
    } else if member.dialing {
        ("连接中", egui::Color32::YELLOW)
    } else if member.tree_routed {
        ("待建链", egui::Color32::GRAY)
    } else {
        ("known", egui::Color32::GRAY)
    }
}

fn show_status_summary(ui: &mut egui::Ui, status: &Status) {
    ui.horizontal(|ui| {
        ui.label("状态");
        let color = match status.phase {
            Phase::Online => egui::Color32::from_rgb(60, 160, 80),
            Phase::Error => egui::Color32::from_rgb(200, 60, 60),
            _ => egui::Color32::GRAY,
        };
        ui.colored_label(color, status.phase.label());
        if let Some(ip) = status.assigned {
            ui.label(format!("本机 IP: {ip}"));
        }
        ui.label(format!("连接数: {}", status.connections));
        ui.label(format!(
            "TUN: {}",
            if status.tun_attached { "已附加" } else { "未附加" }
        ));
    });
    if let Some(listen) = &status.listen_addr {
        ui.label(format!("监听: {listen}"));
    }
    if let Some(advertise) = &status.advertise_addr {
        ui.label(format!("advertise: {advertise}"));
    }
    if let Some(derived) = &status.derived_addr {
        ui.label(format!("derived: {derived}"));
    }
    if !status.observed_addrs.is_empty() {
        ui.label(format!("observed: {}", status.observed_addrs.join(", ")));
    }
    if let Some(err) = &status.last_error {
        ui.colored_label(egui::Color32::from_rgb(200, 60, 60), err);
    }
}

fn show_room_summary(ui: &mut egui::Ui, room: &crate::RoomStatus) {
    ui.strong(format!("房间 {}", room.room));
    ui.horizontal(|ui| {
        if let Some(ip) = room.assigned {
            ui.label(format!("IP: {ip}"));
        }
        ui.label(format!("连接数: {}", room.connections));
        ui.label(format!(
            "TUN: {}",
            if room.tun_attached { "已附加" } else { "未附加" }
        ));
    });
    let tree = &room.tree;
    ui.label(format!(
        "tree root: {}  depth: {}  children: {}  backups: {}  roots: {}",
        tree.root.as_deref().map(short_peer).unwrap_or("-"),
        tree.depth,
        tree.children.len(),
        tree.backups.len(),
        tree.roots.len()
    ));
    if let Some(parent) = &tree.parent {
        ui.label(format!("parent: {}", short_peer(parent)));
    }
    if !tree.children.is_empty() {
        ui.label(format!(
            "children: {}",
            tree.children
                .iter()
                .map(|peer| short_peer(peer))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
}

impl eframe::App for AndroidAppUi {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.poll();
        if self.core.is_some() || self.tab == Tab::Logs {
            ui.ctx().request_repaint_after(Duration::from_millis(250));
        }

        let mut fields_changed = false;
        egui::Frame::default()
            .inner_margin(egui::Margin::same(14))
            .show(ui, |ui| {
                ui.heading("P2P LAN");
                ui.label("Android 自动 IPAM 客户端");
                ui.add_space(4.0);
                ui.horizontal(|ui| {
                    ui.selectable_value(&mut self.tab, Tab::Input, "信息输入");
                    ui.selectable_value(&mut self.tab, Tab::Online, "在线列表");
                    ui.selectable_value(&mut self.tab, Tab::Logs, "日志");
                });
                ui.separator();
                match self.tab {
                    Tab::Input => self.tab_input(ui, &mut fields_changed),
                    Tab::Online => self.tab_online(ui),
                    Tab::Logs => self.tab_logs(ui),
                }
            });
        if fields_changed {
            self.save_fields();
        }
    }
}

impl Drop for AndroidAppUi {
    fn drop(&mut self) {
        self.stop();
    }
}

fn split_endpoints(input: &str) -> Vec<String> {
    input
        .split(|c: char| c == ',' || c == ';' || c.is_whitespace())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .collect()
}

fn prefix_mask(prefix: u8) -> u32 {
    if prefix == 0 { 0 } else { u32::MAX << (32 - prefix) }
}

fn parse_subnet(input: &str) -> Result<(Ipv4Addr, u8)> {
    let (addr, prefix) = input
        .split_once('/')
        .with_context(|| format!("子网格式应为 a.b.c.d/len: {input}"))?;
    let addr: Ipv4Addr = addr.trim().parse().context("子网地址无效")?;
    let prefix: u8 = prefix.trim().parse().context("子网前缀无效")?;
    if prefix > 32 {
        bail!("子网前缀必须在 0..=32");
    }
    let net = Ipv4Addr::from(u32::from(addr) & prefix_mask(prefix));
    Ok((net, prefix))
}

fn install_android_fonts(ctx: &egui::Context) {
    let candidates = [
        "/system/fonts/MiSansVF.ttf",
        "/system/fonts/NotoSansCJK-Regular.ttc",
        "/system/fonts/DroidSansFallback.ttf",
        "/system/fonts/NotoSansSC-Regular.otf",
    ];
    for path in candidates {
        let Ok(bytes) = std::fs::read(path) else {
            continue;
        };
        let mut fonts = egui::FontDefinitions::default();
        fonts.font_data.insert(
            "android-cjk".to_owned(),
            std::sync::Arc::new(egui::FontData::from_owned(bytes)),
        );
        for family in [egui::FontFamily::Proportional, egui::FontFamily::Monospace] {
            fonts
                .families
                .entry(family)
                .or_default()
                .insert(0, "android-cjk".to_owned());
        }
        ctx.set_fonts(fonts);
        return;
    }
    tracing::warn!("no Android CJK font found");
}

#[derive(Default, Serialize, Deserialize)]
struct SavedFields {
    #[serde(default)]
    node_name: String,
    #[serde(default)]
    room: String,
    #[serde(default)]
    password: String,
    #[serde(default)]
    known: String,
    #[serde(default)]
    node_password: String,
    #[serde(default)]
    advertise: String,
    #[serde(default)]
    relay_nodes: String,
    #[serde(default)]
    tree_root: bool,
    #[serde(default)]
    keepalive_secs: u64,
    #[serde(default)]
    local_ip: String,
    #[serde(default)]
    subnet: String,
    #[serde(default)]
    mtu: u16,
}

fn load_fields(path: &Path) -> Option<SavedFields> {
    let bytes = std::fs::read(path).ok()?;
    match serde_json::from_slice(&bytes) {
        Ok(fields) => Some(fields),
        Err(err) => {
            tracing::warn!(%err, path = %path.display(), "read Android UI fields failed");
            None
        }
    }
}

fn write_fields(path: &Path, fields: &SavedFields) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("create Android UI dir {}", parent.display()))?;
    }
    let data = serde_json::to_vec_pretty(fields).context("serialize Android UI fields")?;
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, data)
        .with_context(|| format!("write Android UI fields {}", tmp.display()))?;
    std::fs::rename(&tmp, path)
        .with_context(|| format!("replace Android UI fields {}", path.display()))?;
    Ok(())
}
