#![allow(dead_code, clippy::unwrap_used)]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU16, Ordering};

use bytes::{BufMut, BytesMut};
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
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "eof",
            ));
        }
        let (prefix, rest) = line.trim_end_matches(&['\r', '\n'][..]).split_at(1);
        match prefix {
            "+" => Ok(Reply::Simple(rest.to_owned())),
            "-" => Ok(Reply::Error(rest.to_owned())),
            ":" => Ok(Reply::Integer(
                rest.parse().map_err(|_| std::io::Error::other("bad int"))?,
            )),
            "$" => {
                let len: isize = rest.parse().map_err(|_| std::io::Error::other("bad len"))?;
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
        let offset = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
        let addr = SocketAddr::from(([127, 0, 0, 1], base.wrapping_add(offset)));
        if std::net::TcpListener::bind(addr).is_ok() {
            return addr;
        }
    }
}

pub struct RunningNode {
    pub cfg: NodeConfig,
    pub node: KvNode,
    pub shutdown: watch::Sender<bool>,
    pub handle: tokio::task::JoinHandle<anyhow::Result<()>>,
}

pub async fn spawn_node(cfg: NodeConfig, partition: Partition) -> RunningNode {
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

pub async fn stop_node(r: RunningNode) -> NodeConfig {
    let _ = r.shutdown.send(true);
    let _ = r.handle.await;
    r.cfg
}
