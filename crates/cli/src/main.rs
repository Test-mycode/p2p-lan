//! CLI front-end for the p2p-lan core.

use anyhow::Result;
use clap::Parser;
use p2p_lan::{
    CoreConfig, DEFAULT_MTU, Phase, Status, default_node_name, resolve_endpoints, run_core,
};
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use tokio::sync::{Notify, mpsc, watch};

#[derive(Debug, Parser)]
#[command(version, about = "ant-quic room roster + lazy TUN")]
struct Args {
    /// Room name/number.
    #[arg(long)]
    room: String,
    /// Room password (8–64 chars, upper/lower/digit/special; never sent on the wire).
    #[arg(long)]
    password: String,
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
    /// Explicitly mapped underlay address. Only set when UDP port forwarding exists.
    #[arg(long)]
    advertise: Option<SocketAddr>,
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
    /// Serve as a candidate root for the M3 control tree.
    #[arg(long)]
    tree_root: bool,
    /// Join as a relay/hole-punch node without creating a TUN.
    #[arg(long)]
    relay_only: bool,
    /// Temporarily disabled: WAN coordinator FOAF competes with the
    /// GossipRuntime receive loop. Accepted for command compatibility.
    #[arg(long)]
    wan_discovery: bool,
    /// Optional JSON status snapshot path.
    #[arg(long)]
    status_json: Option<PathBuf>,
    /// Known relay node(s) for ant-quic fallback; hostnames are accepted.
    #[arg(long = "relay-node")]
    relay_node: Vec<String>,
    /// Optional JSON array of RoomSpec for multi-room startup.
    #[arg(long)]
    rooms_file: Option<PathBuf>,
}

impl From<Args> for CoreConfig {
    fn from(args: Args) -> Self {
        Self {
            room: args.room,
            password: args.password,
            node_name: args.name.unwrap_or_else(default_node_name),
            ip: args.ip,
            listen: args.listen,
            peers: Vec::new(),
            advertise: args.advertise,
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
            wan_discovery: args.wan_discovery,
            rooms: Vec::new(),
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("p2p_lan=info,saorsa_gossip_transport=warn,saorsa_gossip_membership=warn,saorsa_gossip_pubsub=warn,ant_quic=warn,ant_quic::silent_drop=off")),
        )
        .init();

    let args = Args::parse();
    let peers = resolve_endpoints(&args.peer)?;
    let relay_nodes = resolve_endpoints(&args.relay_node)?;
    let rooms_file = args.rooms_file.clone();
    let mut config: CoreConfig = args.into();
    config.peers = peers;
    config.relay_nodes = relay_nodes;
    if let Some(path) = rooms_file {
        let bytes = std::fs::read(&path)
            .map_err(|err| anyhow::anyhow!("read rooms file {}: {err}", path.display()))?;
        let rooms: Vec<p2p_lan::RoomSpec> = serde_json::from_slice(&bytes)
            .map_err(|err| anyhow::anyhow!("parse rooms file {}: {err}", path.display()))?;
        config.rooms = rooms;
    }
    config.validate()?;

    let status = Arc::new(RwLock::new(Status {
        phase: Phase::Joining,
        ..Default::default()
    }));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let reconnect = Arc::new(Notify::new());
    let (_command_tx, command_rx) = mpsc::unbounded_channel();
    let (_room_tx, room_rx) = mpsc::unbounded_channel();
    let core = tokio::spawn(run_core(
        config,
        Arc::clone(&status),
        shutdown_rx,
        reconnect,
        command_rx,
        room_rx,
    ));
    let signal = tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = shutdown_tx.send(true);
    });

    match core.await {
        Ok(result) => result?,
        Err(err) => return Err(err.into()),
    }
    signal.abort();
    Ok(())
}
