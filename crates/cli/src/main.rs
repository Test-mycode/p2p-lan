//! CLI front-end for the p2p-lan core.

use anyhow::Result;
use clap::Parser;
use p2p_lan::{
    CoreConfig, DEFAULT_MTU, default_node_name, resolve_advertise, resolve_endpoints, spawn_core,
};
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;

mod web;

#[derive(Debug, Parser)]
#[command(version, about = "ant-quic room roster + lazy TUN")]
struct Args {
    /// Room name/number. Required unless --web-listen is used.
    #[arg(long, required_unless_present = "web_listen")]
    room: Option<String>,
    /// Room password. Required unless --web-listen is used.
    #[arg(long, required_unless_present = "web_listen")]
    password: Option<String>,
    /// Node display name. Defaults to the OS hostname.
    #[arg(long)]
    name: Option<String>,
    /// Fixed virtual IP. Omit for automatic allocation.
    #[arg(long)]
    ip: Option<Ipv4Addr>,
    /// Local ant-quic UDP listen address.
    #[arg(long, default_value = "0.0.0.0:9000")]
    listen: SocketAddr,
    /// Bootstrap/known peers. Repeat for multiple seeds; hostnames and IPs
    /// are accepted as `host:port`.
    #[arg(long = "peer")]
    peer: Vec<String>,
    /// Node admission password. Required only when the known node requires auth.
    #[arg(long)]
    node_password: Option<String>,
    /// Explicitly mapped underlay address. Hostnames are accepted as host:port;
    /// only set when UDP port forwarding exists.
    #[arg(long)]
    advertise: Option<String>,
    /// TUN adapter name.
    #[arg(long, default_value = "P2PLAN")]
    tun_name: String,
    /// TUN MTU. Default 1100 is safe for IPv4/IPv6 and tree relay; raise it
    /// only after verifying the path MTU.
    #[arg(long, default_value_t = DEFAULT_MTU)]
    mtu: u16,
    /// Room subnet routed through the TUN.
    #[arg(long, default_value = "10.42.0.0/24")]
    subnet: String,
    /// Maximum non-relay connections; relay links are exempt. Over the cap,
    /// the oldest idle non-pinned link is closed.
    #[arg(long, default_value_t = 8)]
    max_conn: usize,
    /// Roster gossip interval in seconds.
    #[arg(long, default_value_t = 5)]
    gossip_secs: u64,
    /// Link heartbeat interval in seconds (1–60).
    #[arg(long, default_value_t = 5)]
    keepalive_secs: u64,
    /// Serve as a control-tree root and hole-punch coordinator candidate.
    #[arg(long)]
    tree_root: bool,
    /// Join as a relay/hole-punch node without creating a TUN.
    #[arg(long)]
    relay_only: bool,
    /// Optional JSON status snapshot path.
    #[arg(long)]
    status_json: Option<PathBuf>,
    /// Known relay node(s) for ant-quic fallback; hostnames are accepted.
    #[arg(long = "relay-node")]
    relay_node: Vec<String>,
    /// Optional JSON array of RoomSpec for multi-room startup.
    #[arg(long)]
    rooms_file: Option<PathBuf>,
    /// Enable the local web admin on this address, e.g. 127.0.0.1:8787.
    #[arg(long)]
    web_listen: Option<SocketAddr>,
    /// Bearer token for the web admin. Generated and printed when omitted.
    #[arg(long)]
    web_token: Option<String>,
}

impl From<Args> for CoreConfig {
    fn from(args: Args) -> Self {
        Self {
            room: args.room.unwrap_or_default(),
            password: args.password.unwrap_or_default(),
            node_name: args.name.unwrap_or_else(default_node_name),
            ip: args.ip,
            listen: args.listen,
            peers: Vec::new(),
            advertise: None,
            node_password: args.node_password,
            tun_name: args.tun_name,
            mtu: args.mtu,
            subnet: args.subnet,
            max_conn: args.max_conn,
            gossip_secs: args.gossip_secs,
            keepalive_secs: args.keepalive_secs,
            status_json: args.status_json,
            relay_nodes: Vec::new(),
            tree_root: args.tree_root,
            relay_only: args.relay_only,
            rooms: Vec::new(),
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let web_logs = web::WebLogBuffer::new();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("p2p_lan=info,saorsa_gossip_transport=warn,saorsa_gossip_membership=warn,saorsa_gossip_pubsub=warn,ant_quic=warn,ant_quic::silent_drop=off")),
        )
        .with_ansi(false)
        .with_writer(web_logs.clone())
        .init();

    let args = Args::parse();
    let peers = resolve_endpoints(&args.peer)?;
    let relay_nodes = resolve_endpoints(&args.relay_node)?;
    let advertise = resolve_advertise(args.advertise.as_deref())?;
    let rooms_file = args.rooms_file.clone();
    let web_mode = args.web_listen.is_some();
    let room_given = args.room.as_deref().is_some_and(|v| !v.trim().is_empty());
    let password_given = args
        .password
        .as_deref()
        .is_some_and(|v| !v.is_empty());
    let web_listen = args.web_listen;
    let web_token = args.web_token.clone();
    let mut config: CoreConfig = args.into();
    config.peers = peers;
    config.relay_nodes = relay_nodes;
    config.advertise = advertise;
    if let Some(path) = rooms_file {
        let bytes = std::fs::read(&path)
            .map_err(|err| anyhow::anyhow!("read rooms file {}: {err}", path.display()))?;
        let rooms: Vec<p2p_lan::RoomSpec> = serde_json::from_slice(&bytes)
            .map_err(|err| anyhow::anyhow!("parse rooms file {}: {err}", path.display()))?;
        config.rooms = rooms;
    }

    if web_mode && room_given != password_given {
        anyhow::bail!("--room and --password must be provided together");
    }
    let start_initial = !web_mode || (room_given && password_given);
    if start_initial {
        config.validate()?;
    }
    let runtime = if start_initial {
        web::new_runtime(spawn_core(config)?)
    } else {
        web::new_empty_runtime()
    };
    if let Some(listen) = web_listen {
        let token = match web_token {
            Some(token) if !token.trim().is_empty() => token,
            _ => web::random_token()?,
        };
        web::serve(listen, token, web_logs, runtime.clone()).await?;
    }

    tokio::signal::ctrl_c().await?;
    runtime.lock().await.stop();
    Ok(())
}
