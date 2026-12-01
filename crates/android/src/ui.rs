//! Minimal Android egui surface.
//!
//! Two-phase startup:
//! 1. Join the room with `defer_tun`; the core receives an automatic IP.
//! 2. Establish VpnService with that IP/subnet, then attach its fd to the
//!    running room through `CoreHandle::attach_tun`.

use crate::{
    CoreConfig, CoreHandle, Phase, RoomSpec, attach_tun, clear_tun_fd, default_node_name,
    resolve_endpoints, start,
};
use crate::platform::VpnBridge;
use anyhow::{Context, Result, bail};
use eframe::egui;
use serde::{Deserialize, Serialize};
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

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
    room: String,
    password: String,
    known: String,
    node_name: String,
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
            room,
            password,
            known,
            node_name,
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
        let peers = resolve_endpoints(&[self.known.clone()])?;
        let room = self.room.trim().to_owned();
        let spec = RoomSpec {
            room: room.clone(),
            password: self.password.clone(),
            ip,
            subnet: format!("{net}/{prefix}"),
            tun_name: "android".to_owned(),
            mtu: self.mtu,
            tree_root: false,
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
                match attach_tun(core, &room, fd) {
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
}

impl eframe::App for AndroidAppUi {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.poll();
        if self.core.is_some() {
            ui.ctx().request_repaint_after(Duration::from_millis(250));
        }

        let mut fields_changed = false;
        egui::Frame::default()
            .inner_margin(egui::Margin::same(14))
            .show(ui, |ui| {
                ui.heading("P2P LAN");
                ui.label("Android 自动 IPAM 客户端");
                ui.add_space(6.0);
                egui::ScrollArea::vertical().show(ui, |ui| {
                    ui.horizontal(|ui| {
                        ui.label("节点名");
                        fields_changed |= ui.text_edit_singleline(&mut self.node_name).changed();
                    });
                    ui.horizontal(|ui| {
                        ui.label("房间号");
                        fields_changed |= ui.text_edit_singleline(&mut self.room).changed();
                    });
                    ui.horizontal(|ui| {
                        ui.label("房间密码");
                        fields_changed |= ui
                            .add(egui::TextEdit::singleline(&mut self.password).password(true))
                            .changed();
                    });
                    ui.horizontal(|ui| {
                        ui.label("已知节点");
                        fields_changed |= ui.text_edit_singleline(&mut self.known).changed();
                    });
                    ui.horizontal(|ui| {
                        ui.label("虚拟 IP（空=自动）");
                        fields_changed |= ui.text_edit_singleline(&mut self.local_ip).changed();
                    });
                    ui.horizontal(|ui| {
                        ui.label("子网");
                        fields_changed |= ui.text_edit_singleline(&mut self.subnet).changed();
                    });
                    ui.horizontal(|ui| {
                        ui.label("MTU");
                        fields_changed |= ui
                        .add(egui::DragValue::new(&mut self.mtu).range(576..=1400))
                        .changed();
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
                    ui.separator();

                    if let Some(core) = &self.core {
                        let status = core
                            .status
                            .read()
                            .map(|status| status.clone())
                            .unwrap_or_default();
                        ui.horizontal(|ui| {
                            ui.label("状态");
                            let color = match status.phase {
                                Phase::Online => egui::Color32::from_rgb(60, 160, 80),
                                Phase::Error => egui::Color32::from_rgb(200, 60, 60),
                                _ => egui::Color32::GRAY,
                            };
                            ui.colored_label(color, status.phase.label());
                        });
                        if let Some(ip) = status.assigned {
                            ui.label(format!("分配 IP: {ip}"));
                        }
                        ui.label(format!(
                            "TUN: {}",
                            if self.attached { "已附加" } else { "未附加" }
                        ));
                        if let Some(listen) = &status.listen_addr {
                            ui.label(format!("监听: {listen}"));
                        }
                        if let Some(err) = &status.last_error {
                            ui.colored_label(egui::Color32::from_rgb(200, 60, 60), err);
                        }
                        egui::CollapsingHeader::new(format!("成员 ({})", status.members.len()))
                            .show(ui, |ui| {
                                for member in &status.members {
                                    ui.label(format!(
                                        "{}  {}  {}{}",
                                        member.name,
                                        member.ip,
                                        if member.connected {
                                            "直连"
                                        } else if member.relayed {
                                            "中继"
                                        } else {
                                            "未连接"
                                        },
                                        if member.kept { " · 保持" } else { "" }
                                    ));
                                }
                            });
                    }
                });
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
