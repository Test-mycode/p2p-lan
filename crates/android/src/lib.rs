//! Android integration crate.
//!
//! The platform-independent networking core lives in `p2p-lan`. Android joins
//! the room first with `RoomSpec::defer_tun`, reads the automatically assigned
//! IP from status, establishes VpnService, then attaches the TUN fd to the
//! already-running room.

pub use p2p_lan as core;
pub use p2p_lan::{
    CoreConfig, CoreHandle, DEFAULT_MTU, MemberStatus, Phase, RoomSpec, RoomStatus, Status,
    StatusHandle, TreeStatus, default_node_name, resolve_endpoints, spawn_core, validate_password,
};

#[cfg(target_os = "android")]
mod platform;
#[cfg(target_os = "android")]
mod ui;

/// Start the control plane first. The primary room must use `defer_tun`.
#[cfg(target_os = "android")]
pub fn start(config: CoreConfig) -> anyhow::Result<CoreHandle> {
    spawn_core(config)
}

/// Install the VpnService fd and ask the running core to attach its TUN.
#[cfg(target_os = "android")]
pub fn attach_tun(handle: &CoreHandle, room: &str, fd: i32) -> anyhow::Result<()> {
    p2p_lan::install_android_tun_fd(fd)?;
    handle.attach_tun(room);
    Ok(())
}

/// Drop a pending TUN fd that was never adopted by the core.
#[cfg(target_os = "android")]
pub fn clear_tun_fd() {
    p2p_lan::clear_android_tun_fd();
}

#[cfg(target_os = "android")]
#[unsafe(no_mangle)]
pub fn android_main(app: winit::platform::android::activity::AndroidApp) {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .try_init();
    let data_base = app.internal_data_path();
    if let Some(dir) = &data_base {
        p2p_lan::set_data_dir(dir.clone());
    }
    let config_path = data_base
        .as_ref()
        .map(|dir| dir.join("p2p-lan").join("android-ui.json"));
    let bridge = platform::VpnBridge::new(&app).map_err(|err| {
        tracing::error!(%err, "initialize Android JNI bridge failed");
        err
    });
    let options = eframe::NativeOptions {
        android_app: Some(app),
        ..Default::default()
    };
    if let Err(err) = eframe::run_native(
        "P2P LAN",
        options,
        Box::new(move |cc| Ok(Box::new(ui::AndroidAppUi::new(cc, bridge, config_path)))),
    ) {
        tracing::error!(%err, "eframe exited with error");
    }
}
