//! Android integration crate.
//!
//! Native Compose UI calls the JNI functions below. The control plane joins
//! the room first with `RoomSpec::defer_tun`, Kotlin establishes VpnService
//! from the assigned IP, then `attachTun` hands the fd to the running core.

pub use p2p_lan as core;
pub use p2p_lan::{
    CoreConfig, CoreHandle, DEFAULT_MTU, MemberStatus, Phase, RoomSpec, RoomStatus, Status,
    StatusHandle, TreeStatus, default_node_name, resolve_endpoints, spawn_core, validate_password,
};

#[cfg(target_os = "android")]
use std::collections::VecDeque;
#[cfg(target_os = "android")]
use std::net::{Ipv4Addr, SocketAddr};
#[cfg(target_os = "android")]
use std::path::PathBuf;
#[cfg(target_os = "android")]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(target_os = "android")]
use std::sync::{LazyLock, Mutex, Once};
#[cfg(target_os = "android")]
use std::time::{SystemTime, UNIX_EPOCH};
#[cfg(target_os = "android")]
use jni::objects::{JObject, JString};
#[cfg(target_os = "android")]
use jni::sys::jstring;
#[cfg(target_os = "android")]
use serde::Deserialize;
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
static CORE: LazyLock<Mutex<Option<CoreHandle>>> = LazyLock::new(|| Mutex::new(None));

#[cfg(target_os = "android")]
static LOG_INIT: Once = Once::new();

#[cfg(target_os = "android")]
static LOGCAT_ENABLED: AtomicBool = AtomicBool::new(false);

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
mod logcat {
    use std::ffi::{CStr, CString};
    use std::os::raw::{c_char, c_int};

    #[link(name = "log")]
    unsafe extern "C" {
        fn __android_log_write(prio: c_int, tag: *const c_char, text: *const c_char) -> c_int;
    }

    unsafe extern "C" {
        fn __system_property_get(name: *const c_char, value: *mut c_char) -> c_int;
    }

    pub fn enabled() -> bool {
        let Ok(name) = CString::new("debug.p2plan.logcat") else {
            return false;
        };
        let mut value = [0 as c_char; 92];
        let len = unsafe { __system_property_get(name.as_ptr(), value.as_mut_ptr()) };
        if len <= 0 {
            return false;
        }
        let value = unsafe { CStr::from_ptr(value.as_ptr()) };
        value.to_string_lossy().trim() == "1"
    }

    pub fn write(tag: &str, text: &str) {
        let Ok(tag) = CString::new(tag) else {
            return;
        };
        let Ok(text) = CString::new(text) else {
            return;
        };
        // ANDROID_LOG_INFO
        unsafe {
            let _ = __android_log_write(4, tag.as_ptr(), text.as_ptr());
        }
    }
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
        if LOGCAT_ENABLED.load(Ordering::Relaxed) {
            logcat::write("p2p-lan", &line);
        }
        if let Ok(mut logs) = log_buffer().lock() {
            if logs.len() >= LOG_LIMIT {
                logs.pop_front();
            }
            logs.push_back(line);
        }
    }
}

#[cfg(target_os = "android")]
fn init_logging() {
    LOG_INIT.call_once(|| {
        let logcat_enabled = logcat::enabled();
        LOGCAT_ENABLED.store(logcat_enabled, Ordering::Relaxed);
        let default_filter = if cfg!(debug_assertions) {
            "p2p_lan=debug,saorsa_gossip_transport=warn,saorsa_gossip_membership=warn,saorsa_gossip_pubsub=warn,ant_quic=warn,ant_quic::silent_drop=off"
        } else {
            "p2p_lan=info,saorsa_gossip_transport=warn,saorsa_gossip_membership=warn,saorsa_gossip_pubsub=warn,ant_quic=warn,ant_quic::silent_drop=off"
        };
        let filter = tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(default_filter));
        use tracing_subscriber::prelude::*;
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .finish()
            .with(LogBufferLayer)
            .try_init();
    });
}

#[cfg(target_os = "android")]
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct StartRequest {
    room: String,
    password: String,
    node_name: String,
    known: Vec<String>,
    node_password: Option<String>,
    advertise: Option<String>,
    relay_nodes: Vec<String>,
    tree_root: bool,
    keepalive_secs: u64,
    local_ip: Option<String>,
    subnet: String,
    mtu: u16,
    listen_port: u16,
}

#[cfg(target_os = "android")]
impl StartRequest {
    fn into_config(self) -> anyhow::Result<CoreConfig> {
        let room = self.room.trim().to_owned();
        let peers = resolve_endpoints(&self.known)?;
        let relay_nodes = resolve_endpoints(&self.relay_nodes)?;
        let local_ip = match self
            .local_ip
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            Some(value) => Some(
                value
                    .parse::<Ipv4Addr>()
                    .map_err(|err| anyhow::anyhow!("本机虚拟 IP 无效: {value}: {err}"))?,
            ),
            None => None,
        };
        let subnet = if self.subnet.trim().is_empty() {
            "10.42.0.0/24".to_owned()
        } else {
            self.subnet.trim().to_owned()
        };
        let mtu = if self.mtu == 0 { DEFAULT_MTU } else { self.mtu };
        let node_name = if self.node_name.trim().is_empty() {
            default_node_name()
        } else {
            self.node_name.trim().to_owned()
        };
        let advertise = match self
            .advertise
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            Some(value) => Some(
                value
                    .parse()
                    .map_err(|err| anyhow::anyhow!("advertise 地址无效: {value}: {err}"))?,
            ),
            None => None,
        };
        let node_password = self
            .node_password
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned);
        let spec = RoomSpec {
            room: room.clone(),
            password: self.password.clone(),
            ip: local_ip,
            subnet: subnet.clone(),
            tun_name: "android".to_owned(),
            mtu,
            tree_root: self.tree_root,
            max_tree_children: 8,
            observer_parents: 1,
            relay_only: false,
            defer_tun: true,
        };
        let config = CoreConfig {
            room,
            password: self.password,
            node_name,
            ip: local_ip,
            listen: SocketAddr::from(([0, 0, 0, 0], self.listen_port)),
            peers,
            advertise,
            node_password,
            relay_nodes,
            keepalive_secs: if self.keepalive_secs == 0 {
                5
            } else {
                self.keepalive_secs
            },
            tree_root: self.tree_root,
            tun_name: "android".to_owned(),
            mtu,
            subnet,
            rooms: vec![spec],
            ..Default::default()
        };
        config.validate()?;
        Ok(config)
    }
}

#[cfg(target_os = "android")]
fn jstring_to_string(env: &mut jni::JNIEnv, value: &JString) -> anyhow::Result<String> {
    Ok(env
        .get_string(value)
        .map_err(|err| anyhow::anyhow!("decode JNI string: {err}"))?
        .into())
}

#[cfg(target_os = "android")]
fn string_result(env: &mut jni::JNIEnv, value: String) -> jstring {
    env.new_string(value)
        .map(|string| string.into_raw())
        .unwrap_or(std::ptr::null_mut())
}

#[cfg(target_os = "android")]
fn stop_core_locked(core: &mut Option<CoreHandle>) {
    if let Some(mut core) = core.take() {
        core.stop();
    }
}

#[cfg(target_os = "android")]
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_p2plan_NativeBridge_setDataDir(
    mut env: jni::JNIEnv,
    _this: JObject,
    path: JString,
) -> jstring {
    init_logging();
    let result = jstring_to_string(&mut env, &path).map(|path| {
        p2p_lan::set_data_dir(PathBuf::from(path));
    });
    match result {
        Ok(()) => string_result(&mut env, String::new()),
        Err(err) => string_result(&mut env, format!("{err:#}")),
    }
}

#[cfg(target_os = "android")]
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_p2plan_NativeBridge_start(
    mut env: jni::JNIEnv,
    _this: JObject,
    config_json: JString,
) -> jstring {
    init_logging();
    let text = match jstring_to_string(&mut env, &config_json) {
        Ok(text) => text,
        Err(err) => return string_result(&mut env, format!("{err:#}")),
    };
    let request: StartRequest = match serde_json::from_str(&text) {
        Ok(request) => request,
        Err(err) => return string_result(&mut env, format!("启动参数 JSON 无效: {err}")),
    };
    let config = match request.into_config() {
        Ok(config) => config,
        Err(err) => return string_result(&mut env, format!("{err:#}")),
    };
    let mut guard = match CORE.lock() {
        Ok(guard) => guard,
        Err(_) => return string_result(&mut env, "核心锁已损坏".to_owned()),
    };
    if guard.as_ref().is_some_and(CoreHandle::is_running) {
        return string_result(&mut env, "核心已在运行".to_owned());
    }
    stop_core_locked(&mut guard);
    match spawn_core(config) {
        Ok(core) => {
            *guard = Some(core);
            string_result(&mut env, String::new())
        }
        Err(err) => string_result(&mut env, format!("启动核心失败: {err:#}")),
    }
}

#[cfg(target_os = "android")]
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_p2plan_NativeBridge_stop(
    mut env: jni::JNIEnv,
    _this: JObject,
) -> jstring {
    let result = match CORE.lock() {
        Ok(mut guard) => {
            stop_core_locked(&mut guard);
            p2p_lan::clear_android_tun_fd();
            String::new()
        }
        Err(_) => "核心锁已损坏".to_owned(),
    };
    string_result(&mut env, result)
}

#[cfg(target_os = "android")]
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_p2plan_NativeBridge_status(
    mut env: jni::JNIEnv,
    _this: JObject,
) -> jstring {
    let value = match CORE.lock() {
        Ok(guard) => match guard.as_ref() {
            Some(core) => match core.status.read() {
                Ok(status) => {
                    let mut value = serde_json::to_value(&*status).unwrap_or_default();
                    if let Some(object) = value.as_object_mut() {
                        object.insert("running".to_owned(), serde_json::Value::Bool(true));
                    }
                    value
                }
                Err(_) => serde_json::json!({"running": false, "last_error": "状态锁已损坏"}),
            },
            None => serde_json::json!({"running": false}),
        },
        Err(_) => serde_json::json!({"running": false, "last_error": "核心锁已损坏"}),
    };
    string_result(&mut env, serde_json::to_string(&value).unwrap_or_else(|_| "{}".to_owned()))
}

#[cfg(target_os = "android")]
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_p2plan_NativeBridge_logs(
    mut env: jni::JNIEnv,
    _this: JObject,
) -> jstring {
    let value = serde_json::to_string(&log_lines()).unwrap_or_else(|_| "[]".to_owned());
    string_result(&mut env, value)
}

#[cfg(target_os = "android")]
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_p2plan_NativeBridge_clearLogs(
    _mut_env: jni::JNIEnv,
    _this: JObject,
) {
    clear_logs();
}

#[cfg(target_os = "android")]
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_p2plan_NativeBridge_connect(
    mut env: jni::JNIEnv,
    _this: JObject,
    peer: JString,
) -> jstring {
    let result = match jstring_to_string(&mut env, &peer) {
        Ok(peer) => match CORE.lock() {
            Ok(guard) => match guard.as_ref() {
                Some(core) => {
                    core.connect_peer(&peer);
                    String::new()
                }
                None => "核心未启动".to_owned(),
            },
            Err(_) => "核心锁已损坏".to_owned(),
        },
        Err(err) => format!("{err:#}"),
    };
    string_result(&mut env, result)
}

#[cfg(target_os = "android")]
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_p2plan_NativeBridge_disconnect(
    mut env: jni::JNIEnv,
    _this: JObject,
    peer: JString,
) -> jstring {
    let result = match jstring_to_string(&mut env, &peer) {
        Ok(peer) => match CORE.lock() {
            Ok(guard) => match guard.as_ref() {
                Some(core) => {
                    core.disconnect_peer(&peer);
                    String::new()
                }
                None => "核心未启动".to_owned(),
            },
            Err(_) => "核心锁已损坏".to_owned(),
        },
        Err(err) => format!("{err:#}"),
    };
    string_result(&mut env, result)
}

#[cfg(target_os = "android")]
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_p2plan_NativeBridge_attachTun(
    mut env: jni::JNIEnv,
    _this: JObject,
    fd: jni::sys::jint,
    room: JString,
    password: JString,
) -> jstring {
    let result = (|| -> anyhow::Result<()> {
        let room = jstring_to_string(&mut env, &room)?;
        let password = jstring_to_string(&mut env, &password)?;
        if fd < 0 {
            anyhow::bail!("VPN fd 无效: {fd}");
        }
        p2p_lan::install_android_tun_fd(fd)?;
        let guard = CORE
            .lock()
            .map_err(|_| anyhow::anyhow!("核心锁已损坏"))?;
        let Some(core) = guard.as_ref() else {
            p2p_lan::clear_android_tun_fd();
            anyhow::bail!("核心未启动");
        };
        let room_id = p2p_lan::room_id(&room, &password);
        if let Err(err) = core.attach_tun(room_id) {
            p2p_lan::clear_android_tun_fd();
            return Err(err);
        }
        Ok(())
    })();
    match result {
        Ok(()) => string_result(&mut env, String::new()),
        Err(err) => string_result(&mut env, format!("附加 TUN 失败: {err:#}")),
    }
}
