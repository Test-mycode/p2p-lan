//! egui front-end for the p2p-lan core. The core runs in-process; no CLI child.

#![cfg_attr(windows, windows_subsystem = "windows")]

#[cfg(any(windows, target_os = "linux"))]
fn main() -> eframe::Result {
    let (log_tx, log_rx) = std::sync::mpsc::channel();
    let log_file = logging::open_file(&log_path());
    let writer_file = log_file.clone();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                tracing_subscriber::EnvFilter::new("p2p_lan=info,saorsa_gossip_transport=warn,saorsa_gossip_membership=warn,saorsa_gossip_pubsub=warn,ant_quic=warn,ant_quic::silent_drop=off")
            }),
        )
        .with_ansi(false)
        .with_target(false)
        .with_writer(move || logging::LogWriter::new(log_tx.clone(), writer_file.clone()))
        .init();

    if !ensure_single_instance() {
        return Ok(());
    }

    #[cfg(target_os = "linux")]
    prefer_x11_for_close_to_tray();

    let options = eframe::NativeOptions {
        viewport: eframe::egui::ViewportBuilder::default()
            .with_inner_size([1080.0, 780.0])
            .with_icon(icon_data()),
        ..Default::default()
    };
    eframe::run_native(
        "P2P LAN",
        options,
        Box::new(move |cc| Ok(Box::new(app::App::new(cc, log_rx)))),
    )
}

#[cfg(any(windows, target_os = "linux"))]
fn log_path() -> std::path::PathBuf {
    app::config_path().with_file_name("gui.log")
}

#[cfg(not(any(windows, target_os = "linux")))]
fn main() {
    eprintln!("p2p-lan-gui requires Windows or Linux");
}

#[cfg(windows)]
fn ensure_single_instance() -> bool {
    use std::ffi::c_void;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn CreateMutexW(attrs: *mut c_void, owner: i32, name: *const u16) -> *mut c_void;
        fn CloseHandle(handle: *mut c_void) -> i32;
        fn GetLastError() -> u32;
    }
    #[link(name = "user32")]
    unsafe extern "system" {
        fn FindWindowW(class: *const u16, title: *const u16) -> *mut c_void;
        fn ShowWindow(hwnd: *mut c_void, cmd: i32) -> i32;
        fn SetForegroundWindow(hwnd: *mut c_void) -> i32;
    }

    let name: Vec<u16> = "Local\\p2p-lan-gui-v1\0".encode_utf16().collect();
    let handle = unsafe { CreateMutexW(std::ptr::null_mut(), 0, name.as_ptr()) };
    if handle.is_null() {
        return true;
    }
    if unsafe { GetLastError() } == 183 {
        unsafe { CloseHandle(handle) };
        let title: Vec<u16> = "P2P LAN\0".encode_utf16().collect();
        let hwnd = unsafe { FindWindowW(std::ptr::null(), title.as_ptr()) };
        if !hwnd.is_null() {
            unsafe {
                ShowWindow(hwnd, 9); // SW_RESTORE
                SetForegroundWindow(hwnd);
            }
        }
        return false;
    }
    // Keep the handle open; the OS releases the mutex when the process exits.
    let _ = handle;
    true
}


#[cfg(target_os = "linux")]
fn ensure_single_instance() -> bool {
    use std::fs::OpenOptions;
    use std::os::unix::io::AsRawFd;
    use std::path::PathBuf;

    #[link(name = "c")]
    unsafe extern "C" {
        fn flock(fd: i32, operation: i32) -> i32;
    }
    const LOCK_EX: i32 = 2;
    const LOCK_NB: i32 = 4;

    let base = std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/tmp"));
    let user = std::env::var("USER").unwrap_or_else(|_| "default".to_owned());
    let path = base.join(format!("p2p-lan-gui-{user}.lock"));
    let Ok(file) = OpenOptions::new().create(true).write(true).open(&path) else {
        return true;
    };
    if unsafe { flock(file.as_raw_fd(), LOCK_EX | LOCK_NB) } != 0 {
        return false;
    }
    // Keep the lock fd open for the process lifetime.
    std::mem::forget(file);
    true
}

#[cfg(any(windows, target_os = "linux"))]
fn icon_data() -> eframe::egui::IconData {
    eframe::egui::IconData {
        rgba: icon_rgba(),
        width: 32,
        height: 32,
    }
}

#[cfg(any(windows, target_os = "linux"))]
fn icon_rgba() -> Vec<u8> {
    const S: u32 = 32;
    let c = (S as f32 - 1.0) / 2.0;
    let mut rgba = Vec::with_capacity((S * S * 4) as usize);
    for y in 0..S {
        for x in 0..S {
            let d = (((x as f32) - c).powi(2) + ((y as f32) - c).powi(2)).sqrt();
            let opaque = (9.0..=13.0).contains(&d) || d <= 4.0;
            rgba.extend_from_slice(if opaque {
                &[37, 99, 235, 255]
            } else {
                &[0, 0, 0, 0]
            });
        }
    }
    rgba
}

#[cfg(any(windows, target_os = "linux"))]
mod logging {
    use std::fs::{File, OpenOptions};
    use std::io::{self, Seek, SeekFrom, Write};
    use std::path::Path;
    use std::sync::mpsc::Sender;
    use std::sync::{Arc, Mutex};

    const MAX_FILE_BYTES: u64 = 16 * 1024 * 1024;

    pub struct LogWriter {
        tx: Sender<String>,
        file: Option<Arc<Mutex<FileSink>>>,
        buf: Vec<u8>,
    }

    pub struct FileSink {
        file: File,
        written: u64,
    }

    impl LogWriter {
        pub fn new(tx: Sender<String>, file: Option<Arc<Mutex<FileSink>>>) -> Self {
            Self {
                tx,
                file,
                buf: Vec::new(),
            }
        }

        fn emit(&mut self, line: &[u8]) {
            let text = String::from_utf8_lossy(line).trim_end().to_owned();
            if text.is_empty() {
                return;
            }
            let _ = self.tx.send(text.clone());
            if let Some(file) = &self.file
                && let Ok(mut sink) = file.lock()
            {
                let _ = sink.write_line(text.as_bytes());
            }
        }
    }

    impl Write for LogWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.buf.extend_from_slice(buf);
            while let Some(pos) = self.buf.iter().position(|b| *b == b'\n') {
                let line: Vec<u8> = self.buf.drain(..=pos).collect();
                self.emit(&line);
            }
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            if !self.buf.is_empty() {
                let line = std::mem::take(&mut self.buf);
                self.emit(&line);
            }
            Ok(())
        }
    }

    impl FileSink {
        fn write_line(&mut self, line: &[u8]) -> io::Result<()> {
            if self.written >= MAX_FILE_BYTES {
                self.file.set_len(0)?;
                self.file.seek(SeekFrom::Start(0))?;
                self.written = 0;
            }
            self.file.write_all(line)?;
            self.file.write_all(b"\n")?;
            self.written += line.len() as u64 + 1;
            Ok(())
        }
    }

    pub fn open_file(path: &Path) -> Option<Arc<Mutex<FileSink>>> {
        if let Some(parent) = path.parent()
            && let Err(err) = std::fs::create_dir_all(parent)
        {
            eprintln!("create GUI log dir {}: {err}", parent.display());
            return None;
        }
        // `.append(true)` cannot truncate an existing file on Windows, so the
        // 16 MiB cap would fail every write once reached. Open read/write and
        // seek to the end; this keeps `set_len(0)` usable for rotation.
        let mut file = match OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(path)
        {
            Ok(file) => file,
            Err(err) => {
                eprintln!("open GUI log {}: {err}", path.display());
                return None;
            }
        };
        let written = file.metadata().map(|m| m.len()).unwrap_or(0);
        if let Err(err) = file.seek(SeekFrom::End(0)) {
            eprintln!("seek GUI log {}: {err}", path.display());
            return None;
        }
        Some(Arc::new(Mutex::new(FileSink { file, written })))
    }
}



#[cfg(target_os = "linux")]
fn prefer_x11_for_close_to_tray() {
    // winit's Wayland backend explicitly cannot hide/unminimize a window
    // (Window::set_visible is a no-op). Use XWayland when available so the
    // close-to-tray behavior can unmap the X11 window.
    if std::env::var_os("P2P_LAN_ALLOW_WAYLAND").is_some() {
        return;
    }
    if std::env::var_os("DISPLAY").is_some() {
        unsafe {
            std::env::remove_var("WAYLAND_DISPLAY");
            std::env::remove_var("WAYLAND_SOCKET");
        }
    }
}

#[cfg(windows)]
fn native_set_window_visible(frame: &eframe::Frame, visible: bool) {
    use raw_window_handle::{HasWindowHandle, RawWindowHandle};
    if let Some(window) = frame.winit_window()
        && let Ok(handle) = window.window_handle()
        && let RawWindowHandle::Win32(win32) = handle.as_raw()
    {
        #[link(name = "user32")]
        unsafe extern "system" {
            fn ShowWindow(hwnd: *mut core::ffi::c_void, cmd: i32) -> i32;
            fn SetForegroundWindow(hwnd: *mut core::ffi::c_void) -> i32;
        }
        let hwnd = win32.hwnd.get() as *mut core::ffi::c_void;
        unsafe {
            ShowWindow(hwnd, if visible { 9 } else { 0 });
            if visible {
                SetForegroundWindow(hwnd);
            }
        }
    }
}

#[cfg(target_os = "linux")]
fn native_set_window_visible(frame: &eframe::Frame, visible: bool) {
    use raw_window_handle::{
        HasDisplayHandle, HasWindowHandle, RawDisplayHandle, RawWindowHandle,
    };
    let Some(window) = frame.winit_window() else {
        return;
    };
    let Ok(win_handle) = window.window_handle() else {
        return;
    };
    let Ok(disp_handle) = window.display_handle() else {
        return;
    };
    match (win_handle.as_raw(), disp_handle.as_raw()) {
        (RawWindowHandle::Xlib(win), RawDisplayHandle::Xlib(disp)) => {
            #[link(name = "X11")]
            unsafe extern "C" {
                fn XUnmapWindow(display: *mut core::ffi::c_void, window: u64) -> i32;
                fn XMapWindow(display: *mut core::ffi::c_void, window: u64) -> i32;
                fn XRaiseWindow(display: *mut core::ffi::c_void, window: u64) -> i32;
                fn XFlush(display: *mut core::ffi::c_void) -> i32;
            }
            let display = disp
                .display
                .map(|ptr| ptr.as_ptr())
                .unwrap_or(std::ptr::null_mut());
            unsafe {
                if visible {
                    XMapWindow(display, win.window);
                    XRaiseWindow(display, win.window);
                } else {
                    XUnmapWindow(display, win.window);
                }
                XFlush(display);
            }
        }
        (RawWindowHandle::Xcb(win), RawDisplayHandle::Xcb(disp)) => {
            #[link(name = "xcb")]
            unsafe extern "C" {
                fn xcb_unmap_window(conn: *mut core::ffi::c_void, window: u32) -> i32;
                fn xcb_map_window(conn: *mut core::ffi::c_void, window: u32) -> i32;
                fn xcb_flush(conn: *mut core::ffi::c_void) -> i32;
            }
            let conn = disp
                .connection
                .map(|ptr| ptr.as_ptr())
                .unwrap_or(std::ptr::null_mut());
            unsafe {
                if visible {
                    xcb_map_window(conn, win.window.get());
                } else {
                    xcb_unmap_window(conn, win.window.get());
                }
                xcb_flush(conn);
            }
        }
        _ => {
            // Wayland: no portable unmap; fall back to the winit viewport
            // command and let the compositor decide.
            window.set_visible(visible);
        }
    }
}

#[cfg(any(windows, target_os = "linux"))]
mod app {
    use super::native_set_window_visible;
    use eframe::egui;
    use p2p_lan::{
        CoreConfig, CoreHandle, DEFAULT_MTU, Phase, RoomSpec, Status, default_node_name,
        resolve_endpoints, spawn_core, validate_password,
    };
    use serde::{Deserialize, Serialize};
    use std::collections::VecDeque;
    use std::net::{Ipv4Addr, SocketAddr};
    use std::path::PathBuf;
    use std::sync::mpsc::Receiver;
    use std::time::Duration;

    fn member_path(member: &p2p_lan::MemberStatus) -> &'static str {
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

    #[derive(Clone, Serialize, Deserialize)]
    struct SavedRoom {
        room: String,
        password: String,
        subnet: String,
        tun_name: String,
        #[serde(default = "default_mtu")]
        mtu: u16,
        ip: String,
        tree_root: bool,
        #[serde(default = "default_tree_children")]
        max_tree_children: u32,
        #[serde(default = "default_observers")]
        observer_parents: u32,
        #[serde(default)]
        relay_only: bool,
    }

    fn default_tree_children() -> u32 {
        8
    }

    fn default_observers() -> u32 {
        1
    }

    fn default_keepalive() -> u64 {
        5
    }

    fn default_mtu() -> u16 {
        DEFAULT_MTU
    }

    fn saved_room_spec(room: &SavedRoom, index: usize) -> Result<RoomSpec, String> {
        let ip = if room.ip.trim().is_empty() {
            None
        } else {
            Some(
                room.ip
                    .trim()
                    .parse::<Ipv4Addr>()
                    .map_err(|err| format!("房间 {} IP 无效: {err}", room.room))?,
            )
        };
        let tun_name = if room.tun_name.trim().is_empty() {
            format!("P2PLAN{}", index + 2)
        } else {
            room.tun_name.trim().to_owned()
        };
        Ok(RoomSpec {
            room: room.room.trim().to_owned(),
            password: room.password.clone(),
            ip,
            subnet: room.subnet.trim().to_owned(),
            tun_name,
            mtu: room.mtu,
            tree_root: room.tree_root,
            max_tree_children: room.max_tree_children,
            observer_parents: room.observer_parents,
            relay_only: room.relay_only,
            defer_tun: false,
        })
    }

    #[derive(Serialize, Deserialize)]
    struct SavedFields {
        room: String,
        password: String,
        #[serde(default)]
        node_name: String,
        known: String,
        #[serde(default)]
        node_password: String,
        advertise: String,
        subnet: String,
        #[serde(default = "default_mtu")]
        mtu: u16,
        #[serde(default)]
        listen_port: u16,
        relay_nodes: String,
        #[serde(default)]
        tree_root: bool,
        #[serde(default)]
        relay_only: bool,
        #[serde(default = "default_keepalive")]
        keepalive_secs: u64,
        #[serde(default)]
        rooms_file: String,
        #[serde(default)]
        extra_rooms: Vec<SavedRoom>,
        auto_ip: bool,
        fixed_ip: String,
    }

    pub struct App {
        room: String,
        password: String,
        node_name: String,
        known: String,
        known_addrs: Vec<SocketAddr>,
        node_password: String,
        advertise: String,
        subnet: String,
        mtu: u16,
        listen_port: u16,
        relay_nodes: String,
        tree_root: bool,
        relay_only: bool,
        keepalive_secs: u64,
        rooms_file: String,
        extra_rooms: Vec<SavedRoom>,
        auto_ip: bool,
        fixed_ip: String,
        core: Option<CoreHandle>,
        status: Option<Status>,
        log_rx: Receiver<String>,
        logs: VecDeque<String>,
        error: Option<String>,
        menu_rx: Receiver<tray_icon::menu::MenuEvent>,
        tray: Option<tray_icon::TrayIcon>,
        quitting: bool,
        hide_pending: bool,
    }

    impl App {
        pub fn new(cc: &eframe::CreationContext<'_>, log_rx: Receiver<String>) -> Self {
            setup_fonts(&cc.egui_ctx);
            let saved = load_fields();
            let (menu_tx, menu_rx) = std::sync::mpsc::channel();
            let ctx = cc.egui_ctx.clone();
            tray_icon::menu::MenuEvent::set_event_handler(Some(std::sync::Arc::new(
                move |event| {
                    let _ = menu_tx.send(event);
                    ctx.request_repaint();
                },
            )));
            Self {
                room: saved
                    .as_ref()
                    .map(|s| s.room.clone())
                    .unwrap_or_else(|| "p2p-test".to_owned()),
                password: saved
                    .as_ref()
                    .map(|s| s.password.clone())
                    .unwrap_or_default(),
                node_name: saved
                    .as_ref()
                    .map(|s| s.node_name.trim().to_owned())
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(default_node_name),
                known: saved.as_ref().map(|s| s.known.clone()).unwrap_or_default(),
                node_password: saved
                    .as_ref()
                    .map(|s| s.node_password.clone())
                    .unwrap_or_default(),
                advertise: saved
                    .as_ref()
                    .map(|s| s.advertise.clone())
                    .unwrap_or_default(),
                subnet: saved
                    .as_ref()
                    .map(|s| s.subnet.clone())
                    .unwrap_or_else(|| "10.42.0.0/24".to_owned()),
                mtu: saved.as_ref().map(|s| s.mtu).unwrap_or_else(default_mtu),
                listen_port: saved.as_ref().map(|s| s.listen_port).unwrap_or(0),
                relay_nodes: saved
                    .as_ref()
                    .map(|s| s.relay_nodes.clone())
                    .unwrap_or_default(),
                tree_root: saved.as_ref().map(|s| s.tree_root).unwrap_or(false),
                relay_only: saved.as_ref().map(|s| s.relay_only).unwrap_or(false),
                keepalive_secs: saved
                    .as_ref()
                    .map(|s| s.keepalive_secs)
                    .unwrap_or_else(default_keepalive),
                rooms_file: saved
                    .as_ref()
                    .map(|s| s.rooms_file.clone())
                    .unwrap_or_default(),
                extra_rooms: saved
                    .as_ref()
                    .map(|s| s.extra_rooms.clone())
                    .unwrap_or_default(),
                auto_ip: saved.as_ref().map(|s| s.auto_ip).unwrap_or(true),
                fixed_ip: saved
                    .as_ref()
                    .map(|s| s.fixed_ip.clone())
                    .unwrap_or_else(|| "10.42.0.3".to_owned()),
                core: None,
                status: None,
                log_rx,
                logs: VecDeque::new(),
                error: None,
                known_addrs: Vec::new(),
                menu_rx,
                tray: create_tray(),
                quitting: false,
                hide_pending: false,
            }
        }

        fn save_fields(&self) {
            let saved = SavedFields {
                room: self.room.clone(),
                password: self.password.clone(),
                node_name: self.node_name.clone(),
                known: self.known.clone(),
                node_password: self.node_password.clone(),
                advertise: self.advertise.clone(),
                subnet: self.subnet.clone(),
                mtu: self.mtu,
                listen_port: self.listen_port,
                relay_nodes: self.relay_nodes.clone(),
                tree_root: self.tree_root,
                relay_only: self.relay_only,
                keepalive_secs: self.keepalive_secs,
                rooms_file: self.rooms_file.clone(),
                extra_rooms: self.extra_rooms.clone(),
                auto_ip: self.auto_ip,
                fixed_ip: self.fixed_ip.clone(),
            };
            if let Err(err) = save_fields(&saved) {
                tracing::warn!(%err, "failed to save GUI fields");
            }
        }

        fn password_error(&self) -> Option<String> {
            validate_password(&self.password)
                .err()
                .map(|e| e.to_string())
        }

        fn start(&mut self) {
            self.error = None;
            if let Some(err) = self.password_error() {
                self.error = Some(err);
                return;
            }
            let Some(config) = self.build_config() else {
                return;
            };
            self.save_fields();
            match spawn_core(config) {
                Ok(core) => {
                    self.core = Some(core);
                    self.status = None;
                    self.logs.clear();
                }
                Err(err) => self.error = Some(format!("启动失败: {err:#}")),
            }
        }

        fn build_config(&mut self) -> Option<CoreConfig> {
            let known_inputs: Vec<String> = self
                .known
                .split(|c: char| c == ',' || c == ';' || c.is_whitespace())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect();
            let peers = match resolve_endpoints(&known_inputs) {
                Ok(peers) => peers,
                Err(err) => {
                    self.error = Some(format!("已知节点地址解析失败: {err:#}"));
                    return None;
                }
            };
            self.known_addrs = peers.clone();
            let node_password = {
                let value = self.node_password.trim();
                (!value.is_empty()).then(|| value.to_owned())
            };
            let advertise = if self.advertise.trim().is_empty() {
                None
            } else {
                match self.advertise.trim().parse::<SocketAddr>() {
                    Ok(addr) => Some(addr),
                    Err(err) => {
                        self.error = Some(format!("advertise 地址无效: {err}"));
                        return None;
                    }
                }
            };
            let fixed_ip = if self.auto_ip {
                None
            } else {
                match self.fixed_ip.trim().parse::<Ipv4Addr>() {
                    Ok(ip) => Some(ip),
                    Err(err) => {
                        self.error = Some(format!("固定 IP 无效: {err}"));
                        return None;
                    }
                }
            };
            let relay_inputs: Vec<String> = self
                .relay_nodes
                .split(|c: char| c == ',' || c == ';' || c.is_whitespace())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect();
            let relay_nodes = match resolve_endpoints(&relay_inputs) {
                Ok(nodes) => nodes,
                Err(err) => {
                    self.error = Some(format!("relay 地址解析失败: {err:#}"));
                    return None;
                }
            };

            let rooms: Vec<RoomSpec> = if !self.rooms_file.trim().is_empty() {
                if !self.extra_rooms.is_empty() {
                    self.error = Some("多房间 JSON 与额外房间列表不能同时使用".to_owned());
                    return None;
                }
                match std::fs::read(self.rooms_file.trim())
                    .map_err(|err| err.to_string())
                    .and_then(|bytes| {
                        serde_json::from_slice(&bytes).map_err(|err| err.to_string())
                    }) {
                    Ok(rooms) => rooms,
                    Err(err) => {
                        self.error = Some(format!("rooms 文件读取失败: {err}"));
                        return None;
                    }
                }
            } else if self.extra_rooms.is_empty() {
                Vec::new()
            } else {
                let mut out = Vec::with_capacity(self.extra_rooms.len() + 1);
                out.push(RoomSpec {
                    room: self.room.trim().to_owned(),
                    password: self.password.clone(),
                    ip: fixed_ip,
                    subnet: self.subnet.trim().to_owned(),
                    tun_name: "P2PLAN".to_owned(),
                    mtu: self.mtu,
                    tree_root: self.tree_root,
                    max_tree_children: default_tree_children(),
                    observer_parents: default_observers(),
                    relay_only: self.relay_only,
                    defer_tun: false,
                });
                for (index, room) in self.extra_rooms.iter().enumerate() {
                    let ip = if room.ip.trim().is_empty() {
                        None
                    } else {
                        match room.ip.trim().parse::<Ipv4Addr>() {
                            Ok(ip) => Some(ip),
                            Err(err) => {
                                self.error =
                                    Some(format!("额外房间 {} 固定 IP 无效: {err}", room.room));
                                return None;
                            }
                        }
                    };
                    let tun_name = if room.tun_name.trim().is_empty() {
                        format!("P2PLAN{}", index + 2)
                    } else {
                        room.tun_name.trim().to_owned()
                    };
                    out.push(RoomSpec {
                        room: room.room.trim().to_owned(),
                        password: room.password.clone(),
                        ip,
                        subnet: room.subnet.trim().to_owned(),
                        tun_name,
                        mtu: room.mtu,
                        tree_root: room.tree_root,
                        max_tree_children: room.max_tree_children,
                        observer_parents: room.observer_parents,
                        relay_only: room.relay_only,
                        defer_tun: false,
                    });
                }
                out
            };
            let config = CoreConfig {
                room: self.room.trim().to_owned(),
                password: self.password.clone(),
                node_name: if self.node_name.trim().is_empty() {
                    default_node_name()
                } else {
                    self.node_name.trim().to_owned()
                },
                ip: fixed_ip,
                listen: SocketAddr::from(([0, 0, 0, 0], self.listen_port)),
                peers,
                advertise,
                node_password,
                tun_name: "P2PLAN".to_owned(),
                mtu: self.mtu,
                subnet: self.subnet.trim().to_owned(),
                max_conn: 8,
                gossip_secs: 5,
                keepalive_secs: self.keepalive_secs,
                status_json: None,
                relay_nodes,
                tree_root: self.tree_root,
                relay_only: self.relay_only,
                rooms,
            };
            if let Err(err) = config.validate() {
                self.error = Some(format!("配置无效: {err:#}"));
                return None;
            }
            Some(config)
        }

        fn clear_member_list(&mut self, phase: Phase) {
            if let Some(status) = &mut self.status {
                status.phase = phase;
                status.connections = 0;
                status.members.clear();
                for room in &mut status.rooms {
                    room.connections = 0;
                    room.members.clear();
                }
            }
        }

        fn stop(&mut self) {
            if let Some(mut core) = self.core.take() {
                core.stop();
                if let Ok(status) = core.status.read() {
                    self.status = Some(status.clone());
                }
                self.clear_member_list(Phase::Stopped);
            }
            self.save_fields();
        }

        fn poll(&mut self) {
            while let Ok(line) = self.log_rx.try_recv() {
                self.logs.push_back(line);
                if self.logs.len() > 2000 {
                    self.logs.pop_front();
                }
            }
            if let Some(core) = &self.core {
                if let Ok(status) = core.status.read() {
                    self.status = Some(status.clone());
                }
            }
            let finished = self.core.as_ref().is_some_and(|core| !core.is_running());
            if finished {
                self.core = None;
            }
        }

        fn tray_events(&mut self, ctx: &egui::Context, frame: &eframe::Frame) {
            if std::mem::take(&mut self.hide_pending) {
                native_set_window_visible(frame, false);
                ctx.send_viewport_cmd(egui::ViewportCommand::Visible(false));
            }
            while let Ok(event) = self.menu_rx.try_recv() {
                if event.id == tray_icon::menu::MenuId::new("p2p-lan-show") {
                    native_set_window_visible(frame, true);
                    ctx.send_viewport_cmd(egui::ViewportCommand::Visible(true));
                    ctx.send_viewport_cmd(egui::ViewportCommand::Minimized(false));
                    ctx.send_viewport_cmd(egui::ViewportCommand::Focus);
                } else if event.id == tray_icon::menu::MenuId::new("p2p-lan-quit") {
                    self.quitting = true;
                    self.save_fields();
                    self.stop();
                    self.tray = None;
                    native_set_window_visible(frame, true);
                    ctx.send_viewport_cmd(egui::ViewportCommand::Visible(true));
                    ctx.send_viewport_cmd(egui::ViewportCommand::Close);
                }
            }
            if ctx.input(|i| i.viewport().close_requested()) {
                if self.quitting {
                    self.stop();
                    self.tray = None;
                } else if self.tray.is_some() {
                    // Hide to the tray instead of exiting. Delay the hide by
                    // one frame: some Linux/winit backends ignore a Visible
                    // command sent in the same frame as CancelClose.
                    self.save_fields();
                    ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
                    native_set_window_visible(frame, false);
                    ctx.send_viewport_cmd(egui::ViewportCommand::Visible(false));
                    self.hide_pending = true;
                    ctx.request_repaint();
                } else {
                    self.save_fields();
                    self.stop();
                }
            }
        }

        fn ui_page(&mut self, root: &mut egui::Ui) {
            let mut start_clicked = false;
            let mut stop_clicked = false;
            let mut reconnect_clicked = false;

            egui::Panel::bottom("log_panel")
                .resizable(true)
                .default_size(220.0)
                .show(root, |ui| {
                    ui.label("日志");
                    egui::ScrollArea::vertical()
                        .stick_to_bottom(true)
                        .auto_shrink([false, false])
                        .show(ui, |ui| {
                            for line in &self.logs {
                                ui.monospace(line);
                            }
                        });
                });

            egui::Panel::left("control_panel")
                .resizable(true)
                .default_size(430.0)
                .show(root, |ui| {
                    egui::ScrollArea::vertical()
                        .auto_shrink([false, false])
                        .show(ui, |ui| {
                            ui.heading("P2P LAN");
                            ui.label("密码策略：8–64 位，至少包含大写、小写、数字和特殊字符。");
                            ui.add_space(6.0);

            egui::Grid::new("form")
                .num_columns(2)
                .spacing([12.0, 8.0])
                .show(ui, |ui| {
                    ui.label("房间");
                    ui.text_edit_singleline(&mut self.room);
                    ui.end_row();
                    ui.label("节点名称");
                    ui.text_edit_singleline(&mut self.node_name);
                    ui.end_row();
                    ui.label("密码");
                    ui.add(egui::TextEdit::singleline(&mut self.password).password(true));
                    ui.end_row();
                    ui.label("已知节点");
                    ui.add(
                        egui::TextEdit::multiline(&mut self.known)
                            .desired_rows(2)
                            .hint_text("每行一个 host:port，也可用逗号/空格分隔；留空且监听 0.0.0.0 时走 mDNS 局域网发现"),
                    );
                    ui.end_row();
                    ui.label("节点密码");
                    ui.add(
                        egui::TextEdit::singleline(&mut self.node_password)
                            .password(true)
                            .hint_text("公网节点要求准入时填写"),
                    );
                    ui.end_row();
                    ui.label("advertise");
                    ui.add(
                        egui::TextEdit::singleline(&mut self.advertise)
                            .hint_text("仅真实 UDP 端口转发时填写；否则留空"),
                    );
                    ui.end_row();
                    ui.label("打洞协调候选");
                    ui.checkbox(&mut self.tree_root, "作为控制树 root / 打洞协调候选");
                    ui.end_row();
                    ui.label("纯中继");
                    ui.checkbox(&mut self.relay_only, "不创建 TUN，只转发/打洞");
                    ui.end_row();
                    ui.label("链路心跳(秒)");
                    ui.add(
                        egui::DragValue::new(&mut self.keepalive_secs).range(1..=60),
                    )
                    .on_hover_text("已知/手动保持/近期有数据的链路发送保活包");
                    ui.end_row();
                    ui.label("多房间 JSON");
                    ui.add(
                        egui::TextEdit::singleline(&mut self.rooms_file)
                            .hint_text("RoomSpec[] JSON 文件路径；非空时覆盖单房间"),
                    );
                    ui.end_row();
                    ui.label("relay 节点");
                    ui.text_edit_singleline(&mut self.relay_nodes);
                    ui.end_row();
                    ui.label("子网");
                    ui.text_edit_singleline(&mut self.subnet);
                    ui.end_row();
                    ui.label("MTU");
                    ui.add(egui::DragValue::new(&mut self.mtu).range(576..=1400))
                        .on_hover_text("TUN MTU；默认 1100。调高需确认路径 MTU 与 relay 余量");
                    ui.end_row();
                    ui.label("监听端口");
                    ui.add(egui::DragValue::new(&mut self.listen_port).range(0..=65535))
                        .on_hover_text("0 表示系统随机分配；公网节点建议固定");
                    ui.end_row();
                    ui.label("IP");
                    ui.horizontal(|ui| {
                        ui.radio_value(&mut self.auto_ip, true, "自动");
                        ui.radio_value(&mut self.auto_ip, false, "固定");
                        if !self.auto_ip {
                            ui.text_edit_singleline(&mut self.fixed_ip);
                        }
                    });
                    ui.end_row();
                });

            ui.collapsing(format!("额外房间 ({})", self.extra_rooms.len()), |ui| {
                let mut remove = None;
                let mut runtime_add = None;
                let mut runtime_remove = None;
                for index in 0..self.extra_rooms.len() {
                    ui.push_id(index, |ui| {
                        egui::Grid::new(("extra_room", index))
                            .num_columns(2)
                            .spacing([12.0, 6.0])
                            .show(ui, |ui| {
                                let room = &mut self.extra_rooms[index];
                                ui.label("房间");
                                ui.text_edit_singleline(&mut room.room);
                                ui.end_row();
                                ui.label("密码");
                                ui.add(
                                    egui::TextEdit::singleline(&mut room.password).password(true),
                                );
                                ui.end_row();
                                ui.label("子网");
                                ui.text_edit_singleline(&mut room.subnet);
                                ui.end_row();
                                ui.label("TUN");
                                ui.text_edit_singleline(&mut room.tun_name);
                                ui.end_row();
                                ui.label("MTU");
                                ui.add(egui::DragValue::new(&mut room.mtu).range(576..=1400));
                                ui.end_row();
                                ui.label("IP");
                                ui.text_edit_singleline(&mut room.ip);
                                ui.end_row();
                                ui.label("打洞协调候选");
                                ui.checkbox(&mut room.tree_root, "控制树 root / 协调候选");
                                ui.end_row();
                                ui.label("child 上限");
                                ui.add(
                                    egui::DragValue::new(&mut room.max_tree_children)
                                        .range(1..=64),
                                );
                                ui.end_row();
                                ui.label("observer 连接");
                                ui.add(
                                    egui::DragValue::new(&mut room.observer_parents)
                                        .range(0..=8),
                                );
                                ui.end_row();
                                ui.label("纯中继");
                                ui.checkbox(&mut room.relay_only, "不创建 TUN");
                                ui.end_row();
                                ui.horizontal(|ui| {
                                    if ui.button("运行时加入").clicked() {
                                        runtime_add = Some(index);
                                    }
                                    if ui.button("运行时移除").clicked() {
                                        runtime_remove = Some(index);
                                    }
                                    if ui.button("删除该房间").clicked() {
                                        remove = Some(index);
                                    }
                                });
                                ui.end_row();
                            });
                    });
                    ui.separator();
                }
                if let Some(index) = runtime_add {
                    let room = self.extra_rooms[index].clone();
                    match saved_room_spec(&room, index) {
                        Ok(spec) => match &self.core {
                            Some(core) => {
                                core.add_room(spec);
                            }
                            None => self.error = Some("先启动核心再运行时加入房间".to_owned()),
                        },
                        Err(err) => self.error = Some(err),
                    }
                }
                if let Some(index) = runtime_remove {
                    let room = self.extra_rooms[index].clone();
                    let room_id = p2p_lan::room_id(room.room.trim(), &room.password);
                    match &self.core {
                        Some(core) => {
                            core.remove_room(room_id);
                            self.error = None;
                        }
                        None => self.error = Some("先启动核心再运行时移除房间".to_owned()),
                    }
                }
                if ui.button("添加额外房间").clicked() {
                    self.extra_rooms.push(SavedRoom {
                        room: format!("room{}", self.extra_rooms.len() + 2),
                        password: String::new(),
                        subnet: "10.42.1.0/24".to_owned(),
                        tun_name: String::new(),
                        mtu: self.mtu,
                        ip: String::new(),
                        tree_root: false,
                        max_tree_children: default_tree_children(),
                        observer_parents: default_observers(),
                        relay_only: false,
                    });
                }
                if let Some(index) = remove {
                    self.extra_rooms.remove(index);
                }
            });

            ui.add_space(6.0);
            let pw_error = self.password_error();
            if let Some(err) = &pw_error {
                ui.colored_label(egui::Color32::YELLOW, err);
            }
            ui.horizontal(|ui| {
                if ui
                    .add_enabled(
                        self.core.is_none() && pw_error.is_none(),
                        egui::Button::new("启动"),
                    )
                    .clicked()
                {
                    start_clicked = true;
                }
                if ui
                    .add_enabled(self.core.is_some(), egui::Button::new("停止"))
                    .clicked()
                {
                    stop_clicked = true;
                }
                if ui
                    .add_enabled(self.core.is_some(), egui::Button::new("重连"))
                    .clicked()
                {
                    reconnect_clicked = true;
                }
                if self.core.is_some() {
                    ui.spinner();
                }
            });
                        });
                });

            egui::CentralPanel::default().show(root, |ui| {
                egui::ScrollArea::both()
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
            if let Some(status) = &self.status {
                ui.add_space(4.0);
                let color = match status.phase {
                    Phase::Online => egui::Color32::LIGHT_GREEN,
                    Phase::Joining | Phase::Reconnecting => egui::Color32::YELLOW,
                    Phase::Error => egui::Color32::RED,
                    Phase::Stopped | Phase::Idle => egui::Color32::GRAY,
                };
                ui.horizontal(|ui| {
                    ui.label("状态:");
                    ui.colored_label(color, status.phase.label());
                    if let Some(ip) = status.assigned {
                        ui.label(format!("  本机 IP: {ip}"));
                    }
                    ui.label(format!("  连接数: {}", status.connections));
                });
                if status.listen_addr.is_some()
                    || status.advertise_addr.is_some()
                    || !status.observed_addrs.is_empty()
                {
                    ui.horizontal_wrapped(|ui| {
                        ui.label("listen:");
                        ui.monospace(status.listen_addr.as_deref().unwrap_or("-"));
                        ui.add_space(12.0);
                        ui.label("advertise:");
                        ui.monospace(status.advertise_addr.as_deref().unwrap_or("自动"));
                        ui.add_space(12.0);
                        ui.label("local:");
                        ui.monospace(status.derived_addr.as_deref().unwrap_or("-"));
                    });
                    if !status.observed_addrs.is_empty() {
                        ui.horizontal_wrapped(|ui| {
                            ui.label("observed:");
                            for addr in &status.observed_addrs {
                                ui.monospace(addr);
                            }
                        });
                    }
                }
                for room in &status.rooms {
                    ui.label(format!(
                        "room {}  IP {}  conn {}",
                        room.room,
                        room.assigned
                            .map(|ip| ip.to_string())
                            .unwrap_or_else(|| "-".to_owned()),
                        room.connections
                    ));
                    let root = room.tree.root.as_deref().unwrap_or("-");
                    let short_root = if root.len() > 16 { &root[..16] } else { root };
                    ui.label(format!(
                        "tree d{} children {}/{} backups {} roots {} reparent {} probe {} root {}",
                        room.tree.depth,
                        room.tree.children.len(),
                        room.tree.max_children,
                        room.tree.backups.len(),
                        room.tree.roots.len(),
                        room.tree.reparents,
                        room.tree.probe_timeouts,
                        short_root
                    ));
                }
                if let Some(err) = &status.last_error {
                    ui.colored_label(egui::Color32::RED, err);
                }

                ui.separator();
                let mut connect_request: Option<String> = None;
                let mut disconnect_request: Option<String> = None;
                let known_addrs = &self.known_addrs;
                ui.label(format!("成员 ({})", status.members.len()));
                egui::ScrollArea::horizontal().show(ui, |ui| {
                ui.scope(|ui| {
                    ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Extend);
                    egui::Grid::new("members_table")
                        .striped(true)
                        .num_columns(7)
                        .spacing([12.0, 4.0])
                        .show(ui, |ui| {
                            ui.strong("操作");
                            ui.strong("Peer");
                            ui.strong("名称");
                            ui.strong("IP");
                            ui.strong("状态");
                            ui.strong("路径");
                            ui.strong("地址");
                            ui.end_row();
                            for m in &status.members {
                                let peer = m.peer.as_str();
                                let short = if peer.len() > 16 { &peer[..16] } else { peer };
                                let self_ip = status.assigned.map(|ip| ip.to_string());
                                let is_self = self_ip.as_deref() == Some(m.ip.as_str());
                                let is_configured_known = m.addrs.iter().any(|addr| {
                                    addr.parse::<SocketAddr>()
                                        .is_ok_and(|addr| known_addrs.contains(&addr))
                                });
                                let (state, state_color) = if is_self {
                                    ("self", egui::Color32::GRAY)
                                } else if m.kept && m.connected && m.relayed {
                                    ("中继保持", egui::Color32::YELLOW)
                                } else if m.kept && m.connected {
                                    ("保持中", egui::Color32::LIGHT_GREEN)
                                } else if m.connected {
                                    ("临时连接", egui::Color32::LIGHT_BLUE)
                                } else if m.dialing {
                                    ("连接中", egui::Color32::YELLOW)
                                } else if m.tree_routed {
                                    ("待建链", egui::Color32::GRAY)
                                } else {
                                    ("known", egui::Color32::GRAY)
                                };
                                if is_self {
                                    ui.label("-");
                                } else if is_configured_known {
                                    ui.label("已知");
                                } else if m.kept {
                                    if ui
                                        .add_enabled(self.core.is_some(), egui::Button::new("断开"))
                                        .clicked()
                                    {
                                        disconnect_request = Some(m.peer.clone());
                                    }
                                } else if m.connected {
                                    if ui
                                        .add_enabled(self.core.is_some(), egui::Button::new("保持"))
                                        .on_hover_text("转为常连；当前连接是临时传输连接")
                                        .clicked()
                                    {
                                        connect_request = Some(m.peer.clone());
                                    }
                                } else if m.dialing {
                                    ui.add_enabled(false, egui::Button::new("连接中"));
                                } else if ui
                                    .add_enabled(self.core.is_some(), egui::Button::new("连接"))
                                    .clicked()
                                {
                                    connect_request = Some(m.peer.clone());
                                }
                                ui.monospace(short).on_hover_text(peer);
                                ui.monospace(&m.name).on_hover_text(&m.name);
                                ui.monospace(m.ip.as_str());
                                ui.colored_label(state_color, state);
                                ui.monospace(member_path(m));
                                if m.addrs.is_empty() {
                                    ui.monospace("-");
                                } else {
                                    ui.vertical(|ui| {
                                        for addr in &m.addrs {
                                            ui.monospace(addr).on_hover_text(addr);
                                        }
                                    });
                                }
                                ui.end_row();
                            }
                        });
                });
                });
                if let Some(peer) = connect_request {
                    if let Some(core) = &self.core {
                        core.connect_peer(&peer);
                    }
                }
                if let Some(peer) = disconnect_request {
                    if let Some(core) = &self.core {
                        core.disconnect_peer(&peer);
                    }
                }
            } else {
                ui.add_space(4.0);
                ui.label("暂无状态（启动后每秒刷新）");
            }

            if let Some(err) = &self.error {
                ui.colored_label(egui::Color32::RED, err);
            }
                    });
            });

            if start_clicked {
                self.start();
            }
            if stop_clicked {
                self.stop();
            }
            if reconnect_clicked && self.core.is_some() {
                // The core has no in-place session rebuild yet; a local
                // stop/start gives the button real semantics.
                self.stop();
                self.start();
            }
        }
    }

    impl eframe::App for App {
        fn ui(&mut self, ui: &mut egui::Ui, frame: &mut eframe::Frame) {
            self.poll();
            self.tray_events(ui.ctx(), frame);
            egui::Frame::default()
                .inner_margin(egui::Margin::same(14))
                .show(ui, |ui| self.ui_page(ui));
            // Keep polling tray menu events even when the room is stopped or
            // the window is hidden to the tray.
            ui.ctx().request_repaint_after(Duration::from_millis(250));
        }
    }

    impl Drop for App {
        fn drop(&mut self) {
            self.stop();
        }
    }

pub(crate) fn config_path() -> PathBuf {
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
        base.join("p2p-lan").join("gui.json")
    }

    fn load_fields() -> Option<SavedFields> {
        let path = config_path();
        let data = std::fs::read(&path).ok()?;
        match serde_json::from_slice(&data) {
            Ok(fields) => Some(fields),
            Err(err) => {
                tracing::warn!(%err, path = %path.display(), "failed to read GUI fields");
                None
            }
        }
    }

    fn save_fields(saved: &SavedFields) -> std::io::Result<()> {
        let path = config_path();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let data = serde_json::to_vec_pretty(saved)
            .map_err(|err| std::io::Error::other(format!("serialize GUI fields: {err}")))?;
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, data)?;
        let _ = std::fs::remove_file(&path);
        std::fs::rename(&tmp, path)
    }

    fn setup_fonts(ctx: &egui::Context) {
        let mut fonts = egui::FontDefinitions::default();
        let candidates: &[&str] = if cfg!(windows) {
            &[r"C:\Windows\Fonts\msyh.ttc"]
        } else {
            &[
                "/usr/share/fonts/truetype/noto/NotoSansCJK-Regular.ttc",
                "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
                "/usr/share/fonts/truetype/wqy/wqy-microhei.ttc",
                "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
            ]
        };
        for path in candidates {
            if let Ok(bytes) = std::fs::read(path) {
                let name = "p2p-cjk".to_owned();
                fonts
                    .font_data
                    .insert(name.clone(), egui::FontData::from_owned(bytes).into());
                if let Some(family) = fonts.families.get_mut(&egui::FontFamily::Proportional) {
                    family.insert(0, name);
                }
                break;
            }
        }
        ctx.set_fonts(fonts);
    }

    fn create_tray() -> Option<tray_icon::TrayIcon> {
        use tray_icon::menu::{Menu, MenuItem};
        let menu = Menu::new();
        let show = MenuItem::with_id("p2p-lan-show", "显示主窗口", true, None);
        let quit = MenuItem::with_id("p2p-lan-quit", "退出", true, None);
        menu.append_items(&[&show, &quit]).ok()?;
        let icon = tray_icon::Icon::from_rgba(crate::icon_rgba(), 32, 32).ok()?;
        tray_icon::TrayIconBuilder::new()
            .with_menu(Box::new(menu))
            .with_menu_on_left_click(false)
            .with_tooltip("P2P LAN")
            .with_icon(icon)
            .build()
            .ok()
    }
}
