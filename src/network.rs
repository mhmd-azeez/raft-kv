use std::collections::HashSet;
use std::future::Future;
use std::io;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use openraft::error::{
    NetworkError, RPCError, ReplicationClosed, StreamingError, Timeout, Unreachable,
};
use openraft::network::{RPCOption, RPCTypes, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{EntryOf, SnapshotMetaOf, SnapshotOf, VoteOf};
use openraft::{BasicNode, EntryPayload, RaftNetworkV2};
use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

use crate::store::{KvPairs, MAX_KEY_LEN};
use crate::types::{
    ByteBuf, Command, KvOp, KvReply, TypeConfig, WireAppendResult, cbor_decode, cbor_encode,
};

pub const SNAPSHOT_SHA256_HEADER: &str = "x-snapshot-sha256";
const MAX_APPEND_BYTES: usize = 8 * 1024 * 1024;
const APPEND_PAYLOAD_TIMEOUT: Duration = Duration::from_secs(5);
const FORWARD_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Default)]
pub struct Partition(Arc<RwLock<HashSet<u64>>>);

impl Partition {
    pub fn isolate(&self, id: u64) {
        self.0.write().expect("partition lock").insert(id);
    }
    pub fn heal(&self, id: u64) {
        self.0.write().expect("partition lock").remove(&id);
    }
    pub fn is_blocked(&self, from: u64, to: u64) -> bool {
        let s = self.0.read().expect("partition lock");
        s.contains(&from) || s.contains(&to)
    }
}

pub fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(2))
        .build()
        .expect("build http client")
}

pub async fn forward_rpc(
    client: &reqwest::Client,
    addr: &str,
    op: &KvOp,
) -> Result<KvReply, String> {
    let body = cbor_encode(op).map_err(|e| e.to_string())?;
    let resp = client
        .post(format!("http://{addr}/raft/forward"))
        .timeout(FORWARD_TIMEOUT)
        .body(body)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }
    let bytes = resp.bytes().await.map_err(|e| e.to_string())?;
    cbor_decode::<Result<KvReply, String>>(&bytes).map_err(|e| e.to_string())?
}

pub fn encode_snapshot(
    vote: &VoteOf<TypeConfig>,
    meta: &SnapshotMetaOf<TypeConfig>,
    pairs: &[(ByteBuf, ByteBuf)],
) -> Result<Vec<u8>, String> {
    cbor_encode(&(vote, meta, pairs)).map_err(|e| e.to_string())
}

pub fn decode_snapshot(
    bytes: &[u8],
) -> Result<(VoteOf<TypeConfig>, SnapshotMetaOf<TypeConfig>, KvPairs), String> {
    let (vote, meta, pairs): (
        VoteOf<TypeConfig>,
        SnapshotMetaOf<TypeConfig>,
        Vec<(ByteBuf, ByteBuf)>,
    ) = cbor_decode(bytes).map_err(|e| e.to_string())?;
    for (k, _) in &pairs {
        if k.is_empty() || k.len() > MAX_KEY_LEN {
            return Err(format!(
                "snapshot key length {} out of bounds (1..={MAX_KEY_LEN})",
                k.len()
            ));
        }
    }
    Ok((vote, meta, Arc::new(pairs)))
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut hex = String::with_capacity(64);
    for b in Sha256::digest(bytes) {
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

fn estimate_entry_bytes(entry: &EntryOf<TypeConfig>) -> usize {
    match &entry.payload {
        EntryPayload::Blank => 64,
        EntryPayload::Normal(Command::Set { key, value }) => 64 + key.len() + value.len(),
        EntryPayload::Normal(Command::Delete { keys }) => {
            64 + keys.iter().map(|k| k.len() + 4).sum::<usize>()
        }
        EntryPayload::Membership(_) => 512,
    }
}

fn bound_entries(mut rpc: AppendEntriesRequest<TypeConfig>) -> AppendEntriesRequest<TypeConfig> {
    let (mut total, mut keep) = (0usize, rpc.entries.len());
    for (idx, entry) in rpc.entries.iter().enumerate() {
        total = total.saturating_add(estimate_entry_bytes(entry));
        if total > MAX_APPEND_BYTES {
            keep = idx.max(1);
            break;
        }
    }
    rpc.entries.truncate(keep);
    rpc
}

#[derive(Clone)]
pub struct NetworkFactory {
    self_id: u64,
    client: reqwest::Client,
    partition: Partition,
}

impl NetworkFactory {
    pub fn new(self_id: u64, client: reqwest::Client, partition: Partition) -> Self {
        Self {
            self_id,
            client,
            partition,
        }
    }
}

pub struct PeerClient {
    self_id: u64,
    target_id: u64,
    addr: String,
    client: reqwest::Client,
    partition: Partition,
}

impl PeerClient {
    async fn post_raw<Resp: DeserializeOwned>(
        &self,
        action: RPCTypes,
        path: &str,
        body: Vec<u8>,
        timeout: Duration,
        extra_header: Option<(&str, String)>,
    ) -> Result<Resp, RPCError<TypeConfig>> {
        if self.partition.is_blocked(self.self_id, self.target_id) {
            return Err(RPCError::Unreachable(Unreachable::new(&io::Error::other(
                "partitioned",
            ))));
        }
        let mut req = self
            .client
            .post(format!("http://{}{path}", self.addr))
            .timeout(timeout)
            .body(body);
        if let Some((k, v)) = extra_header {
            req = req.header(k, v);
        }
        let resp = req.send().await.map_err(|e| {
            if e.is_timeout() {
                RPCError::Timeout(Timeout {
                    action,
                    id: self.self_id,
                    target: self.target_id,
                    timeout,
                })
            } else {
                RPCError::Unreachable(Unreachable::new(&e))
            }
        })?;
        if !resp.status().is_success() {
            return Err(RPCError::Unreachable(Unreachable::new(&io::Error::other(
                format!("HTTP {}", resp.status()),
            ))));
        }
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
        let parsed: Result<Resp, String> =
            cbor_decode(&bytes).map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
        parsed.map_err(|m| RPCError::Network(NetworkError::new(&io::Error::other(m))))
    }

    async fn post_cbor<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        action: RPCTypes,
        path: &str,
        req: &Req,
        timeout: Duration,
    ) -> Result<Resp, RPCError<TypeConfig>> {
        let body = cbor_encode(req).map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
        self.post_raw(action, path, body, timeout, None).await
    }
}

impl RaftNetworkFactory<TypeConfig> for NetworkFactory {
    type Network = PeerClient;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> PeerClient {
        PeerClient {
            self_id: self.self_id,
            target_id: target,
            addr: node.addr.clone(),
            client: self.client.clone(),
            partition: self.partition.clone(),
        }
    }
}

impl RaftNetworkV2<TypeConfig> for PeerClient {
    type SnapshotData = KvPairs;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let bounded = bound_entries(rpc);
        let timeout = if bounded.entries.is_empty() {
            option.soft_ttl()
        } else {
            option.soft_ttl().max(APPEND_PAYLOAD_TIMEOUT)
        };
        let wire: WireAppendResult = self
            .post_cbor(RPCTypes::AppendEntries, "/raft/append", &bounded, timeout)
            .await?;
        Ok(wire.into())
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.post_cbor(RPCTypes::Vote, "/raft/vote", &rpc, option.soft_ttl())
            .await
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, KvPairs>,
        cancel: impl Future<Output = ReplicationClosed> + openraft::OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let body = encode_snapshot(&vote, &snapshot.meta, &snapshot.snapshot)
            .map_err(|m| StreamingError::Network(NetworkError::new(&io::Error::other(m))))?;
        let digest = sha256_hex(&body);
        let send_fut = self.post_raw(
            RPCTypes::InstallSnapshot,
            "/raft/snapshot",
            body,
            option.soft_ttl(),
            Some((SNAPSHOT_SHA256_HEADER, digest)),
        );
        tokio::select! {
            closed = cancel => Err(StreamingError::Closed(closed)),
            res = send_fut => res.map_err(StreamingError::from),
        }
    }
}
