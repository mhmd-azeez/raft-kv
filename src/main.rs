use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::{Context, bail};
use clap::Parser;
use openraft::BasicNode;
use tokio::net::TcpListener;
use tokio::sync::watch;

use raft_kv::network::Partition;
use raft_kv::server::{KvNode, NodeConfig, serve};

#[derive(Debug, Parser)]
#[command(
    name = "raft-kv",
    about = "Durable Raft-backed KV store speaking RESP2"
)]
struct Args {
    #[arg(long)]
    id: u64,
    #[arg(long, default_value = "0.0.0.0:6379")]
    listen_resp: SocketAddr,
    #[arg(long, default_value = "0.0.0.0:7400")]
    listen_raft: SocketAddr,
    #[arg(long)]
    advertise_raft: Option<String>,
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long)]
    bootstrap: bool,
    #[arg(long = "peer", value_name = "ID=ADDR")]
    peers: Vec<String>,
    #[arg(long, default_value_t = 500)]
    snapshot_threshold: u64,
}

fn parse_peers(raw: &[String]) -> anyhow::Result<BTreeMap<u64, BasicNode>> {
    let mut map = BTreeMap::new();
    for item in raw {
        let Some((id_str, addr)) = item.split_once('=') else {
            bail!("invalid --peer '{item}': expected ID=HOST:PORT");
        };
        let id: u64 = id_str
            .parse()
            .with_context(|| format!("invalid node id in --peer '{item}'"))?;
        map.insert(
            id,
            BasicNode {
                addr: addr.to_owned(),
            },
        );
    }
    Ok(map)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let cfg = NodeConfig {
        id: args.id,
        listen_resp: args.listen_resp,
        listen_raft: args.listen_raft,
        advertise_raft: args
            .advertise_raft
            .unwrap_or_else(|| args.listen_raft.to_string()),
        data_dir: args.data_dir,
        snapshot_threshold: args.snapshot_threshold,
        heartbeat_ms: 150,
        election_min_ms: 450,
        election_max_ms: 900,
    };

    let raft_listener = TcpListener::bind(cfg.listen_raft).await?;
    let resp_listener = TcpListener::bind(cfg.listen_resp).await?;
    let node = KvNode::start(&cfg, Partition::default()).await?;

    if args.bootstrap {
        let mut peers = parse_peers(&args.peers)?;
        peers.entry(cfg.id).or_insert_with(|| BasicNode {
            addr: cfg.advertise_raft.clone(),
        });
        node.bootstrap(peers).await?;
    }

    tracing::info!(node_id = cfg.id, resp = %cfg.listen_resp, raft = %cfg.listen_raft, "started");

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        let ctrl_c = tokio::signal::ctrl_c();
        #[cfg(unix)]
        {
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("install SIGTERM handler");
            tokio::select! {
                _ = ctrl_c => {}
                _ = sigterm.recv() => {}
            }
        }
        #[cfg(not(unix))]
        let _ = ctrl_c.await;
        let _ = shutdown_tx.send(true);
    });

    serve(node, raft_listener, resp_listener, shutdown_rx).await
}
