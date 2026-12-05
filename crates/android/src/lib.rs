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

#[cfg(target_os = "android")]
use std::collections::VecDeque;
#[cfg(target_os = "android")]
use std::sync::{LazyLock, Mutex};
#[cfg(target_os = "android")]
use std::time::{SystemTime, UNIX_EPOCH};
#[cfg(target_os = "android")]
use tracing::Subscriber;
#[cfg(target_os = "android")]
use tracing::field::{Field, Visit};
#[cfg(target_os = "android")]
use tracing_subscriber::layer::{Context, Layer};
#[cfg(target_os = "android")]
use tracing_subscriber::registry::LookupSpan;

#[cfg(target_os = "android")]
const LOG_LIMIT: usize = 1000;

#[cfg(target_os = "android")]
static LOG_BUFFER: LazyLock<Mutex<VecDeque<String>>> =
    LazyLock::new(|| Mutex::new(VecDeque::with_capacity(LOG_LIMIT)));

#[cfg(target_os = "android")]
fn log_buffer() -> &'static Mutex<VecDeque<String>> {
    &LOG_BUFFER
}

/// Latest in-app log lines, oldest first.
#[cfg(target_os = "android")]
pub fn log_lines() -> Vec<String> {
    log_buffer()
        .lock()
        .map(|logs| logs.iter().cloned().collect())
        .unwrap_or_default()
}

#[cfg(target_os = "android")]
pub fn clear_logs() {
    if let Ok(mut logs) = log_buffer().lock() {
        logs.clear();
    }
}

#[cfg(target_os = "android")]
#[derive(Default)]
struct LogVisitor {
    fields: String,
}

#[cfg(target_os = "android")]
impl Visit for LogVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if !self.fields.is_empty() {
            self.fields.push(' ');
        }
        self.fields.push_str(field.name());
        self.fields.push('=');
        self.fields.push_str(&format!("{value:?}"));
    }
}

#[cfg(target_os = "android")]
fn format_epoch(secs: u64) -> String {
    let days = (secs / 86_400) as i64;
    let sod = secs % 86_400;
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}Z",
        sod / 3_600,
        (sod % 3_600) / 60,
        sod % 60
    )
}

#[cfg(target_os = "android")]
fn civil_from_days(days_since_epoch: i64) -> (i64, u32, u32) {
    let z = days_since_epoch + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let mut year = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    if month <= 2 {
        year += 1;
    }
    (year, month, day)
}

#[cfg(target_os = "android")]
struct LogBufferLayer;

#[cfg(target_os = "android")]
impl<S> Layer<S> for LogBufferLayer
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
{
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let mut visitor = LogVisitor::default();
        event.record(&mut visitor);
        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_secs())
            .unwrap_or_default();
        let line = format!(
            "{} {:<5} {}: {}",
            format_epoch(secs),
            event.metadata().level(),
            event.metadata().target(),
            visitor.fields
        );
        if let Ok(mut logs) = log_buffer().lock() {
            if logs.len() >= LOG_LIMIT {
                logs.pop_front();
            }
            logs.push_back(line);
        }
    }
}

/// Start the control plane first. The primary room must use `defer_tun`.
#[cfg(target_os = "android")]
pub fn start(config: CoreConfig) -> anyhow::Result<CoreHandle> {
    spawn_core(config)
}

/// Install the VpnService fd and ask the running core to attach its TUN.
#[cfg(target_os = "android")]
pub fn attach_tun(handle: &CoreHandle, room: &str, password: &str, fd: i32) -> anyhow::Result<()> {
    p2p_lan::install_android_tun_fd(fd)?;
    let room_id = p2p_lan::room_id(room, password);
    if let Err(err) = handle.attach_tun(room_id) {
        p2p_lan::clear_android_tun_fd();
        return Err(err);
    }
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
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        tracing_subscriber::EnvFilter::new(
            "p2p_lan=info,saorsa_gossip_transport=warn,saorsa_gossip_membership=warn,saorsa_gossip_pubsub=warn,ant_quic=warn,ant_quic::silent_drop=off",
        )
    });
    use tracing_subscriber::prelude::*;
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .finish()
        .with(LogBufferLayer)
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
