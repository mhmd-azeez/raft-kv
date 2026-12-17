#![allow(dead_code, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::{Duration, Instant};

use bytes::{BufMut, BytesMut};
use openraft::BasicNode;
use openraft::async_runtime::WatchReceiver;
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use raft_kv::network::Partition;
use raft_kv::server::{KvNode, NodeConfig, serve};

#[derive(Debug, PartialEq, Eq)]
pub enum Reply {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
}

pub struct RespClient(BufReader<TcpStream>);

impl RespClient {
    pub async fn connect(addr: SocketAddr) -> std::io::Result<Self> {
        Ok(Self(BufReader::new(TcpStream::connect(addr).await?)))
    }

    pub async fn cmd(&mut self, args: &[&[u8]]) -> std::io::Result<Reply> {
        let mut buf = BytesMut::new();
        buf.put_slice(format!("*{}\r\n", args.len()).as_bytes());
        for a in args {
            buf.put_slice(format!("${}\r\n", a.len()).as_bytes());
            buf.put_slice(a);
            buf.put_slice(b"\r\n");
        }
        self.0.get_mut().write_all(&buf).await?;

        let mut line = String::new();
        if self.0.read_line(&mut line).await? == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        let (prefix, rest) = line.trim_end_matches(['\r', '\n']).split_at(1);
        match prefix {
            "+" => Ok(Reply::Simple(rest.to_owned())),
            "-" => Ok(Reply::Error(rest.to_owned())),
            ":" => Ok(Reply::Integer(rest.parse().unwrap())),
            "$" => {
                let len: isize = rest.parse().unwrap();
                if len < 0 {
                    return Ok(Reply::Bulk(None));
                }
                let mut data = vec![0u8; len as usize];
                self.0.read_exact(&mut data).await?;
                self.0.read_exact(&mut [0u8; 2]).await?;
                Ok(Reply::Bulk(Some(data)))
            }
            other => Err(std::io::Error::other(format!("bad prefix {other}"))),
        }
    }
}

pub fn free_addr(base: u16) -> SocketAddr {
    static NEXT_PORT: AtomicU16 = AtomicU16::new(0);
    loop {
        let port = base.wrapping_add(NEXT_PORT.fetch_add(1, Ordering::Relaxed));
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        if std::net::TcpListener::bind(addr).is_ok() {
            return addr;
        }
    }
}

pub struct RunningNode {
    pub cfg: NodeConfig,
    pub node: KvNode,
    shutdown: watch::Sender<bool>,
    handle: tokio::task::JoinHandle<anyhow::Result<()>>,
}

pub struct TestCluster {
    _tmp: TempDir,
    pub partition: Partition,
    pub nodes: BTreeMap<u64, RunningNode>,
    pub peers: BTreeMap<u64, BasicNode>,
}

impl TestCluster {
    pub async fn start(snapshot_threshold: u64, port_base: u16) -> Self {
        let tmp = TempDir::new().unwrap();
        let partition = Partition::default();
        let mut peers = BTreeMap::new();
        let mut nodes = BTreeMap::new();
        let mut cfgs = Vec::new();
        for id in 1..=3u64 {
            let (resp, raft) = (free_addr(port_base), free_addr(port_base));
            peers.insert(
                id,
                BasicNode {
                    addr: raft.to_string(),
                },
            );
            cfgs.push(NodeConfig {
                id,
                listen_resp: resp,
                listen_raft: raft,
                advertise_raft: raft.to_string(),
                data_dir: tmp.path().join(format!("n{id}")),
                snapshot_threshold,
                heartbeat_ms: 80,
                election_min_ms: 250,
                election_max_ms: 500,
            });
        }
        for cfg in cfgs {
            nodes.insert(cfg.id, Self::spawn(cfg, partition.clone()).await);
        }
        nodes[&1].node.bootstrap(peers.clone()).await.unwrap();
        let cluster = Self {
            _tmp: tmp,
            partition,
            nodes,
            peers,
        };
        cluster.wait_leader(None).await;
        cluster
    }

    async fn spawn(cfg: NodeConfig, partition: Partition) -> RunningNode {
        let raft_l = TcpListener::bind(cfg.listen_raft).await.unwrap();
        let resp_l = TcpListener::bind(cfg.listen_resp).await.unwrap();
        let node = KvNode::start(&cfg, partition).await.unwrap();
        let (shutdown, rx) = watch::channel(false);
        let handle = tokio::spawn(serve(node.clone(), raft_l, resp_l, rx));
        RunningNode {
            cfg,
            node,
            shutdown,
            handle,
        }
    }

    pub async fn stop(&mut self, id: u64) -> NodeConfig {
        let r = self.nodes.remove(&id).unwrap();
        let _ = r.shutdown.send(true);
        let _ = r.handle.await;
        r.cfg
    }

    pub async fn restart(&mut self, cfg: NodeConfig) {
        self.nodes
            .insert(cfg.id, Self::spawn(cfg, self.partition.clone()).await);
    }

    pub async fn wait_leader(&self, exclude: Option<u64>) -> u64 {
        let deadline = Instant::now() + Duration::from_secs(6);
        while Instant::now() < deadline {
            for (&cand, r) in &self.nodes {
                if exclude == Some(cand) {
                    continue;
                }
                let lm = r.node.raft.metrics().borrow_watched().clone();
                if lm.state != openraft::ServerState::Leader {
                    continue;
                }
                let agreeing = self
                    .nodes
                    .iter()
                    .filter(|&(&id, _)| exclude != Some(id))
                    .filter(|(_, n)| {
                        let m = n.node.raft.metrics().borrow_watched().clone();
                        m.current_term == lm.current_term && m.current_leader == Some(cand)
                    })
                    .count();
                if agreeing >= 2 {
                    return cand;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("timed out waiting for leader");
    }

    pub async fn shutdown_all(mut self) {
        let ids: Vec<u64> = self.nodes.keys().copied().collect();
        for id in ids {
            let _ = self.stop(id).await;
        }
    }
}
