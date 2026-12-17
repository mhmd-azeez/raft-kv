use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use bytes::BytesMut;
use openraft::async_runtime::WatchReceiver;
use openraft::error::{ClientWriteError, ForwardToLeader, LinearizableReadError, RaftError};
use openraft::raft::{AppendEntriesRequest, VoteRequest};
use openraft::{BasicNode, Config, EntryPayload, ReadPolicy, Snapshot, SnapshotPolicy};
use serde::{Serialize, de::DeserializeOwned};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::{sync::watch, task::JoinSet};

use crate::network::{
    NetworkFactory, Partition, SNAPSHOT_SHA256_HEADER, decode_snapshot, forward_rpc, http_client,
    sha256_hex,
};
use crate::resp::{MAX_READ_BUF, RespCommand, RespReply, parse_command};
use crate::store::{MAX_KEY_LEN, Store, open_storage};
use crate::types::{
    ByteBuf, Command, KvOp, KvReply, Raft, Response, TypeConfig, WireAppendResult, cbor_decode,
    cbor_encode,
};

const MAX_RPC_BODY_BYTES: usize = 32 * 1024 * 1024;
const MAX_CONNECTIONS: usize = 1024;
const WRITE_FLUSH_THRESHOLD: usize = 64 * 1024;
const IDLE_BUF_CAP_LIMIT: usize = 64 * 1024;

fn validate_key(key: &[u8]) -> Result<(), String> {
    if key.is_empty() {
        Err("ERR key must not be empty".to_owned())
    } else if key.len() > MAX_KEY_LEN {
        Err(format!(
            "ERR key length {} exceeds limit {MAX_KEY_LEN}",
            key.len()
        ))
    } else {
        Ok(())
    }
}

fn validate_command(cmd: &Command) -> Result<(), String> {
    match cmd {
        Command::Set { key, .. } => validate_key(key),
        Command::Delete { keys } => keys.iter().try_for_each(|k| validate_key(k)),
    }
}

fn bad_req<T: DeserializeOwned>(body: &[u8]) -> Result<T, (StatusCode, String)> {
    cbor_decode(body).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))
}

fn cbor_resp<T: Serialize>(value: &T) -> Result<Vec<u8>, (StatusCode, String)> {
    cbor_encode(value).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
}

#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub id: u64,
    pub listen_resp: SocketAddr,
    pub listen_raft: SocketAddr,
    pub advertise_raft: String,
    pub data_dir: PathBuf,
    pub snapshot_threshold: u64,
    pub heartbeat_ms: u64,
    pub election_min_ms: u64,
    pub election_max_ms: u64,
}

#[derive(Clone)]
pub struct KvNode {
    pub id: u64,
    pub raft: Raft,
    pub sm: Store,
    client: reqwest::Client,
    partition: Partition,
}

impl KvNode {
    pub async fn start(cfg: &NodeConfig, partition: Partition) -> anyhow::Result<Self> {
        std::fs::create_dir_all(&cfg.data_dir)?;
        let (log, sm) = open_storage(&cfg.data_dir)?;
        let raft_cfg = Config {
            cluster_name: "raft-kv".to_owned(),
            heartbeat_interval: cfg.heartbeat_ms,
            election_timeout_min: cfg.election_min_ms,
            election_timeout_max: cfg.election_max_ms,
            install_snapshot_timeout: 30_000,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(cfg.snapshot_threshold),
            max_in_snapshot_log_to_keep: 0,
            max_payload_entries: 64,
            ..Default::default()
        }
        .validate()?;
        let client = http_client();
        let net = NetworkFactory::new(cfg.id, client.clone(), partition.clone());
        let raft = Raft::new(cfg.id, Arc::new(raft_cfg), net, log, sm.clone()).await?;
        Ok(Self {
            id: cfg.id,
            raft,
            sm,
            client,
            partition,
        })
    }

    pub async fn bootstrap(&self, peers: BTreeMap<u64, BasicNode>) -> anyhow::Result<()> {
        if self.raft.is_initialized().await? {
            return Ok(());
        }
        match self.raft.initialize(peers).await {
            Ok(()) | Err(RaftError::APIError(openraft::error::InitializeError::NotAllowed(_))) => {
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    async fn forward(&self, fwd: ForwardToLeader<TypeConfig>, op: KvOp) -> Result<KvReply, String> {
        let (Some(leader_id), Some(node)) = (fwd.leader_id, fwd.leader_node) else {
            return Err("ERR no leader known".to_owned());
        };
        if self.partition.is_blocked(self.id, leader_id) {
            return Err("ERR leader unreachable (partitioned)".to_owned());
        }
        forward_rpc(&self.client, &node.addr, &op)
            .await
            .map_err(|e| {
                if e.starts_with("ERR ") {
                    e
                } else {
                    format!("ERR forward failed: {e}")
                }
            })
    }

    pub async fn exec(&self, op: KvOp, allow_forward: bool) -> Result<KvReply, String> {
        match op {
            KvOp::Get(key) => {
                validate_key(&key)?;
                match self.raft.ensure_linearizable(ReadPolicy::ReadIndex).await {
                    Ok(_) => self
                        .sm
                        .get(key.into_vec())
                        .await
                        .map(|v| KvReply::Value(v.map(ByteBuf::from)))
                        .map_err(|e| format!("ERR {e}")),
                    Err(RaftError::APIError(LinearizableReadError::ForwardToLeader(fwd)))
                        if allow_forward =>
                    {
                        self.forward(fwd, KvOp::Get(key)).await
                    }
                    Err(RaftError::APIError(LinearizableReadError::ForwardToLeader(_))) => {
                        Err("ERR not leader".to_owned())
                    }
                    Err(e) => Err(format!("ERR linearizable read failed: {e}")),
                }
            }
            KvOp::Write(cmd) => {
                validate_command(&cmd)?;
                let backup = allow_forward.then(|| cmd.clone());
                match self.raft.client_write(cmd).await {
                    Ok(resp) => Ok(KvReply::Write(resp.data)),
                    Err(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd))) => {
                        let Some(cmd) = backup else {
                            return Err("ERR not leader".to_owned());
                        };
                        self.forward(fwd, KvOp::Write(cmd)).await
                    }
                    Err(e) => Err(format!("ERR write failed: {e}")),
                }
            }
        }
    }

    pub fn info_string(&self) -> String {
        let m = self.raft.metrics().borrow_watched().clone();
        format!(
            "# Raft\r\nnode_id:{}\r\nrole:{:?}\r\ncurrent_term:{}\r\ncurrent_leader:{:?}\r\nlast_log_index:{:?}\r\nlast_applied:{:?}\r\nsnapshot:{:?}\r\n",
            m.id,
            m.state,
            m.current_term,
            m.current_leader,
            m.last_log_index,
            m.last_applied.map(|id| id.index),
            m.snapshot.map(|id| id.index),
        )
    }
}

pub async fn serve(
    node: KvNode,
    raft_listener: TcpListener,
    resp_listener: TcpListener,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let app = Router::new()
        .route("/raft/vote", post(rpc_vote))
        .route("/raft/append", post(rpc_append))
        .route("/raft/snapshot", post(rpc_snapshot))
        .route("/raft/forward", post(rpc_forward))
        .layer(DefaultBodyLimit::max(MAX_RPC_BODY_BYTES))
        .with_state(node.clone());
    let mut http_shutdown = shutdown.clone();
    let mut http_task = tokio::spawn(async move {
        axum::serve(raft_listener, app)
            .with_graceful_shutdown(async move {
                let _ = http_shutdown.wait_for(|&stop| stop).await;
            })
            .await
    });

    let mut conn_tasks = JoinSet::new();
    while !*shutdown.borrow() {
        let accepted = tokio::select! {
            _ = shutdown.changed() => break,
            res = resp_listener.accept() => res,
        };
        while conn_tasks.try_join_next().is_some() {}
        match accepted {
            Ok((stream, _)) if conn_tasks.len() >= MAX_CONNECTIONS => {
                tracing::warn!("rejecting RESP connection: limit {MAX_CONNECTIONS} reached");
                drop(stream);
            }
            Ok((stream, _)) => {
                let (conn_node, conn_shutdown) = (node.clone(), shutdown.clone());
                conn_tasks.spawn(async move {
                    let _ = handle_resp_conn(stream, conn_node, conn_shutdown).await;
                });
            }
            Err(err) => {
                tracing::warn!(%err, "failed to accept RESP connection");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }

    // Shut down Raft first so in-flight HTTP or RESP handlers unblock promptly.
    let _ = node.raft.shutdown().await;
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        while conn_tasks.join_next().await.is_some() {}
    })
    .await;
    conn_tasks.abort_all();
    while conn_tasks.join_next().await.is_some() {}
    if tokio::time::timeout(Duration::from_secs(2), &mut http_task)
        .await
        .is_err()
    {
        http_task.abort();
        let _ = http_task.await;
    }
    Ok(())
}

async fn rpc_vote(
    State(node): State<KvNode>,
    body: Bytes,
) -> Result<Vec<u8>, (StatusCode, String)> {
    let req: VoteRequest<TypeConfig> = bad_req(&body)?;
    cbor_resp(&node.raft.vote(req).await.map_err(|e| e.to_string()))
}

async fn rpc_append(
    State(node): State<KvNode>,
    body: Bytes,
) -> Result<Vec<u8>, (StatusCode, String)> {
    let req: AppendEntriesRequest<TypeConfig> = bad_req(&body)?;
    for entry in &req.entries {
        if let EntryPayload::Normal(cmd) = &entry.payload {
            validate_command(cmd).map_err(|e| (StatusCode::BAD_REQUEST, e))?;
        }
    }
    let res: Result<WireAppendResult, String> = node
        .raft
        .append_entries(req)
        .await
        .map(Into::into)
        .map_err(|e| e.to_string());
    cbor_resp(&res)
}

async fn rpc_snapshot(
    State(node): State<KvNode>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Vec<u8>, (StatusCode, String)> {
    let expected = headers
        .get(SNAPSHOT_SHA256_HEADER)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| (StatusCode::BAD_REQUEST, "missing sha256 header".to_owned()))?;
    if sha256_hex(&body) != expected {
        return Err((
            StatusCode::BAD_REQUEST,
            "snapshot sha256 mismatch".to_owned(),
        ));
    }
    let (vote, meta, pairs) = decode_snapshot(&body).map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    let res = node
        .raft
        .install_full_snapshot(
            vote,
            Snapshot {
                meta,
                snapshot: pairs,
            },
        )
        .await
        .map_err(|e| e.to_string());
    cbor_resp(&res)
}

async fn rpc_forward(
    State(node): State<KvNode>,
    body: Bytes,
) -> Result<Vec<u8>, (StatusCode, String)> {
    let op: KvOp = bad_req(&body)?;
    cbor_resp(&node.exec(op, false).await) // `allow_forward = false` enforces single-hop bound.
}

async fn handle_resp_conn(
    mut stream: TcpStream,
    node: KvNode,
    mut shutdown: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let _ = stream.set_nodelay(true);
    let (mut read_buf, mut write_buf) =
        (BytesMut::with_capacity(4096), BytesMut::with_capacity(4096));
    while !*shutdown.borrow() {
        let n = tokio::select! {
            _ = shutdown.changed() => return Ok(()),
            res = stream.read_buf(&mut read_buf) => res?,
        };
        if n == 0 {
            return Ok(());
        }
        let mut close = false;
        loop {
            match parse_command(&mut read_buf) {
                Ok(None) => break,
                Ok(Some(cmd)) => {
                    let reply = match cmd {
                        RespCommand::Ping(None) => RespReply::Simple("PONG"),
                        RespCommand::Ping(Some(msg)) => RespReply::Bulk(Some(msg)),
                        RespCommand::Info => RespReply::Bulk(Some(node.info_string().into_bytes())),
                        RespCommand::Quit => {
                            close = true;
                            RespReply::Simple("OK")
                        }
                        RespCommand::ReplyError(msg) => RespReply::Error(msg),
                        RespCommand::Get(k) => exec_reply(&node, KvOp::Get(ByteBuf::from(k))).await,
                        RespCommand::Set { key, value } => {
                            let cmd = Command::Set {
                                key: ByteBuf::from(key),
                                value: ByteBuf::from(value),
                            };
                            exec_reply(&node, KvOp::Write(cmd)).await
                        }
                        RespCommand::Delete(keys) => {
                            let cmd = Command::Delete {
                                keys: keys.into_iter().map(ByteBuf::from).collect(),
                            };
                            exec_reply(&node, KvOp::Write(cmd)).await
                        }
                    };
                    reply.encode(&mut write_buf);
                    if close {
                        break;
                    }
                    if write_buf.len() >= WRITE_FLUSH_THRESHOLD {
                        stream.write_all(&write_buf).await?;
                        write_buf.clear();
                    }
                }
                Err(err) => {
                    RespReply::Error(format!("ERR protocol error: {err}")).encode(&mut write_buf);
                    close = true;
                    break;
                }
            }
        }
        if !close && read_buf.len() > MAX_READ_BUF {
            RespReply::Error("ERR frame exceeds connection buffer limit".to_owned())
                .encode(&mut write_buf);
            close = true;
        }
        if !write_buf.is_empty() {
            stream.write_all(&write_buf).await?;
            write_buf.clear();
        }
        if read_buf.is_empty() && read_buf.capacity() > IDLE_BUF_CAP_LIMIT {
            read_buf = BytesMut::with_capacity(4096);
        }
        if write_buf.capacity() > IDLE_BUF_CAP_LIMIT {
            write_buf = BytesMut::with_capacity(4096);
        }
        if close {
            return Ok(());
        }
    }
    Ok(())
}

async fn exec_reply(node: &KvNode, op: KvOp) -> RespReply {
    match node.exec(op, true).await {
        Ok(KvReply::Value(v)) => RespReply::Bulk(v.map(ByteBuf::into_vec)),
        Ok(KvReply::Write(Response::Ok)) => RespReply::Simple("OK"),
        Ok(KvReply::Write(Response::Deleted(n))) => RespReply::Integer(n as i64),
        Err(e) => RespReply::Error(e),
    }
}
