//! Loopback-first web admin for the CLI.
//!
//! The page mirrors the desktop GUI: launch configuration, member actions,
//! status and the tracing log. It is bearer-token protected; the token is
//! printed at startup and never embedded in the page.

use anyhow::Result;
use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header::AUTHORIZATION},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
};
use p2p_lan::{
    CoreConfig, CoreHandle, RoomSpec, Status, StatusHandle, resolve_endpoints, spawn_core,
};
use serde::Deserialize;
use std::collections::VecDeque;
use std::io::{self, Write};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex, RwLock};
use tokio::sync::Mutex as AsyncMutex;
use tracing_subscriber::fmt::MakeWriter;

const LOG_LIMIT: usize = 2000;

#[derive(Default)]
struct LogState {
    lines: VecDeque<String>,
    pending_bytes: Vec<u8>,
    pending_line: String,
}

#[derive(Clone, Default)]
pub(crate) struct WebLogBuffer {
    state: Arc<Mutex<LogState>>,
}

impl WebLogBuffer {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn push(&self, bytes: &[u8]) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        state.pending_bytes.extend_from_slice(bytes);
        {
            let LogState {
                pending_bytes,
                pending_line,
                ..
            } = &mut *state;
            decode_pending_utf8(pending_bytes, pending_line);
        }
        while let Some(pos) = state.pending_line.find('\n') {
            let mut line: String = state.pending_line.drain(..=pos).collect();
            line.pop();
            if line.ends_with('\r') {
                line.pop();
            }
            push_line(&mut state.lines, line);
        }
    }

    fn snapshot(&self) -> Vec<String> {
        let Ok(state) = self.state.lock() else {
            return Vec::new();
        };
        state.lines.iter().cloned().collect()
    }
}

fn push_line(lines: &mut VecDeque<String>, line: String) {
    if line.is_empty() {
        return;
    }
    lines.push_back(line);
    while lines.len() > LOG_LIMIT {
        lines.pop_front();
    }
}

/// Decode only complete UTF-8 sequences. `tracing_subscriber` may call
/// `write()` in arbitrary chunks, splitting a multi-byte CJK character.
fn decode_pending_utf8(pending: &mut Vec<u8>, line: &mut String) {
    loop {
        match std::str::from_utf8(pending) {
            Ok(text) => {
                line.push_str(text);
                pending.clear();
                return;
            }
            Err(err) if err.error_len().is_none() => {
                let valid = err.valid_up_to();
                if valid == 0 {
                    return;
                }
                if let Ok(text) = std::str::from_utf8(&pending[..valid]) {
                    line.push_str(text);
                }
                pending.drain(..valid);
                return;
            }
            Err(err) => {
                let valid = err.valid_up_to();
                if valid > 0 {
                    if let Ok(text) = std::str::from_utf8(&pending[..valid]) {
                        line.push_str(text);
                    }
                }
                let invalid = err.error_len().unwrap_or(1).min(pending.len() - valid);
                if invalid == 0 {
                    return;
                }
                line.push('\u{FFFD}');
                pending.drain(..valid + invalid);
            }
        }
    }
}

pub(crate) struct WebLogWriter {
    buffer: WebLogBuffer,
}

impl Write for WebLogWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.buffer.push(buf);
        io::stdout().write_all(buf)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        io::stdout().flush()
    }
}

impl<'a> MakeWriter<'a> for WebLogBuffer {
    type Writer = WebLogWriter;

    fn make_writer(&'a self) -> Self::Writer {
        WebLogWriter {
            buffer: self.clone(),
        }
    }
}

pub(crate) struct WebRuntime {
    core: Option<CoreHandle>,
    status: StatusHandle,
}

impl WebRuntime {
    pub(crate) fn new(core: CoreHandle) -> Self {
        let status = Arc::clone(&core.status);
        Self {
            core: Some(core),
            status,
        }
    }

    fn empty() -> Self {
        Self {
            core: None,
            status: Arc::new(RwLock::new(Status::default())),
        }
    }

    pub(crate) fn stop(&mut self) {
        if let Some(mut core) = self.core.take() {
            core.stop();
        }
    }

    fn replace(&mut self, core: CoreHandle) {
        self.stop();
        self.status = Arc::clone(&core.status);
        self.core = Some(core);
    }

    fn status(&self) -> Option<Status> {
        self.status.read().ok().map(|status| status.clone())
    }
}

pub(crate) type SharedRuntime = Arc<AsyncMutex<WebRuntime>>;

pub(crate) fn new_runtime(core: CoreHandle) -> SharedRuntime {
    Arc::new(AsyncMutex::new(WebRuntime::new(core)))
}

pub(crate) fn new_empty_runtime() -> SharedRuntime {
    Arc::new(AsyncMutex::new(WebRuntime::empty()))
}

#[derive(Clone)]
struct WebState {
    runtime: SharedRuntime,
    logs: WebLogBuffer,
    token: Arc<String>,
}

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
    listen: Option<String>,
    tree_root: bool,
    keepalive_secs: u64,
    local_ip: Option<String>,
    subnet: String,
    mtu: u16,
    relay_only: bool,
}

pub(crate) async fn serve(
    listen: SocketAddr,
    token: String,
    logs: WebLogBuffer,
    runtime: SharedRuntime,
) -> Result<()> {
    if !listen.ip().is_loopback() {
        eprintln!(
            "WARN web admin is listening on non-loopback {listen}; use an SSH tunnel or reverse proxy with TLS"
        );
    }
    let listener = tokio::net::TcpListener::bind(listen).await?;
    let actual = listener.local_addr().unwrap_or(listen);
    println!("web admin: http://{actual}/ (Authorization: Bearer {token})");
    let state = WebState {
        runtime,
        logs,
        token: Arc::new(token),
    };
    let app = Router::new()
        .route("/", get(page))
        .route("/api/status", get(api_status))
        .route("/api/logs", get(api_logs))
        .route("/api/start", post(api_start))
        .route("/api/stop", post(api_stop))
        .route("/api/reconnect", post(api_reconnect))
        .route("/api/peers/{peer}/connect", post(api_connect))
        .route("/api/peers/{peer}/disconnect", post(api_disconnect))
        .with_state(state);
    let server = axum::serve(listener, app);
    tokio::spawn(async move {
        if let Err(err) = server.await {
            eprintln!("web admin server stopped: {err}");
        }
    });
    Ok(())
}

pub(crate) fn random_token() -> Result<String> {
    let bytes: [u8; 32] = rand::random();
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

async fn page() -> Html<&'static str> {
    Html(include_str!("web.html"))
}

fn authorized(headers: &HeaderMap, state: &WebState) -> bool {
    let Some(value) = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let Some(value) = value.strip_prefix("Bearer ") else {
        return false;
    };
    constant_time_eq(value.as_bytes(), state.token.as_bytes())
}

fn unauthorized() -> Response {
    (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response()
}

async fn api_status(State(state): State<WebState>, headers: HeaderMap) -> Response {
    if !authorized(&headers, &state) {
        return unauthorized();
    }
    let guard = state.runtime.lock().await;
    let running = guard.core.as_ref().is_some_and(CoreHandle::is_running);
    let mut value = serde_json::to_value(guard.status().unwrap_or_default()).unwrap_or_default();
    if let Some(object) = value.as_object_mut() {
        object.insert("running".to_owned(), serde_json::Value::Bool(running));
    }
    Json(value).into_response()
}

async fn api_logs(State(state): State<WebState>, headers: HeaderMap) -> Response {
    if !authorized(&headers, &state) {
        return unauthorized();
    }
    Json(state.logs.snapshot()).into_response()
}

async fn api_start(
    State(state): State<WebState>,
    headers: HeaderMap,
    Json(request): Json<StartRequest>,
) -> Response {
    if !authorized(&headers, &state) {
        return unauthorized();
    }
    let config = match build_config(request) {
        Ok(config) => config,
        Err(err) => return (StatusCode::BAD_REQUEST, format!("{err:#}\n")).into_response(),
    };
    let core = match spawn_core(config) {
        Ok(core) => core,
        Err(err) => return (StatusCode::BAD_REQUEST, format!("{err:#}\n")).into_response(),
    };
    state.runtime.lock().await.replace(core);
    (StatusCode::OK, "ok\n").into_response()
}

async fn api_stop(State(state): State<WebState>, headers: HeaderMap) -> Response {
    if !authorized(&headers, &state) {
        return unauthorized();
    }
    state.runtime.lock().await.stop();
    (StatusCode::OK, "ok\n").into_response()
}

async fn api_reconnect(State(state): State<WebState>, headers: HeaderMap) -> Response {
    if !authorized(&headers, &state) {
        return unauthorized();
    }
    let guard = state.runtime.lock().await;
    let Some(core) = guard.core.as_ref() else {
        return (StatusCode::SERVICE_UNAVAILABLE, "core stopped\n").into_response();
    };
    core.reconnect();
    (StatusCode::OK, "ok\n").into_response()
}

async fn api_connect(
    State(state): State<WebState>,
    headers: HeaderMap,
    Path(peer): Path<String>,
) -> Response {
    if !authorized(&headers, &state) {
        return unauthorized();
    }
    let guard = state.runtime.lock().await;
    let Some(core) = guard.core.as_ref() else {
        return (StatusCode::SERVICE_UNAVAILABLE, "core stopped\n").into_response();
    };
    core.connect_peer(&peer);
    (StatusCode::OK, "ok\n").into_response()
}

async fn api_disconnect(
    State(state): State<WebState>,
    headers: HeaderMap,
    Path(peer): Path<String>,
) -> Response {
    if !authorized(&headers, &state) {
        return unauthorized();
    }
    let guard = state.runtime.lock().await;
    let Some(core) = guard.core.as_ref() else {
        return (StatusCode::SERVICE_UNAVAILABLE, "core stopped\n").into_response();
    };
    core.disconnect_peer(&peer);
    (StatusCode::OK, "ok\n").into_response()
}

fn build_config(request: StartRequest) -> Result<CoreConfig> {
    let room = request.room.trim().to_owned();
    let peers = resolve_endpoints(&request.known)?;
    let relay_nodes = resolve_endpoints(&request.relay_nodes)?;
    let local_ip = match request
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
    let subnet = if request.subnet.trim().is_empty() {
        "10.42.0.0/24".to_owned()
    } else {
        request.subnet.trim().to_owned()
    };
    let mtu = if request.mtu == 0 {
        p2p_lan::DEFAULT_MTU
    } else {
        request.mtu
    };
    let advertise = match request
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
    let node_password = request
        .node_password
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    let node_name = if request.node_name.trim().is_empty() {
        p2p_lan::default_node_name()
    } else {
        request.node_name.trim().to_owned()
    };
    let listen = match request
        .listen
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        Some(value) => value
            .parse::<SocketAddr>()
            .map_err(|err| anyhow::anyhow!("监听地址无效: {value}: {err}"))?,
        None => "0.0.0.0:9000".parse().expect("literal"),
    };
    let spec = RoomSpec {
        room: room.clone(),
        password: request.password.clone(),
        ip: local_ip,
        subnet: subnet.clone(),
        tun_name: "P2PLAN".to_owned(),
        mtu,
        tree_root: request.tree_root,
        max_tree_children: 8,
        observer_parents: 1,
        relay_only: request.relay_only,
        defer_tun: false,
    };
    let config = CoreConfig {
        room,
        password: request.password,
        node_name,
        ip: local_ip,
        listen,
        peers,
        advertise,
        node_password,
        relay_nodes,
        keepalive_secs: if request.keepalive_secs == 0 {
            5
        } else {
            request.keepalive_secs
        },
        tree_root: request.tree_root,
        tun_name: "P2PLAN".to_owned(),
        mtu,
        subnet,
        relay_only: request.relay_only,
        rooms: vec![spec],
        ..Default::default()
    };
    config.validate()?;
    Ok(config)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_utf8_character_is_not_replaced() {
        let buffer = WebLogBuffer::new();
        let line = "中文日志\n".as_bytes();
        buffer.push(&line[..1]);
        assert!(buffer.snapshot().is_empty());
        buffer.push(&line[1..]);
        assert_eq!(buffer.snapshot(), vec!["中文日志"]);
    }

    #[test]
    fn line_split_across_writes_is_joined() {
        let buffer = WebLogBuffer::new();
        buffer.push(b"hello");
        assert!(buffer.snapshot().is_empty());
        buffer.push(b" world\n");
        assert_eq!(buffer.snapshot(), vec!["hello world"]);
    }
}
