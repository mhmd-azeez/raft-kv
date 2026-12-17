use std::{fmt, io};

use openraft::raft::{AppendError, AppendResult, ConflictHint};
use openraft::type_config::alias::{LogIdOf, VoteOf};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
pub use serde_bytes::ByteBuf;

pub fn cbor_encode<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    ciborium::into_writer(value, &mut buf).map_err(io::Error::other)?;
    Ok(buf)
}

pub fn cbor_decode<T: DeserializeOwned>(mut bytes: &[u8]) -> io::Result<T> {
    let val = ciborium::from_reader(&mut bytes).map_err(io::Error::other)?;
    if !bytes.is_empty() {
        return Err(io::Error::other("trailing bytes after CBOR payload"));
    }
    Ok(val)
}

/// State-machine writes replicated through Raft.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Command {
    Set { key: ByteBuf, value: ByteBuf },
    Delete { keys: Vec<ByteBuf> },
}

impl fmt::Debug for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Set { key, value } => write!(f, "Set({}B => {}B)", key.len(), value.len()),
            Self::Delete { keys } => write!(f, "Delete({} keys)", keys.len()),
        }
    }
}

impl fmt::Display for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Response {
    Ok,
    Deleted(u64),
}

openraft::declare_raft_types!(
    pub TypeConfig:
        D = Command,
        R = Response,
        Node = openraft::BasicNode,
);

pub type Raft = openraft::Raft<TypeConfig, crate::store::Store>;

/// Client KV operation (executed on leader or forwarded once from follower).
#[derive(Debug, Serialize, Deserialize)]
pub enum KvOp {
    Get(ByteBuf),
    Write(Command),
}

#[derive(Debug, Serialize, Deserialize)]
pub enum KvReply {
    Value(Option<ByteBuf>),
    Write(Response),
}

#[derive(Debug, Serialize, Deserialize)]
pub enum WireAppendResult {
    Done(Option<LogIdOf<TypeConfig>>),
    Conflict {
        log_id: LogIdOf<TypeConfig>,
        hint: Option<Vec<LogIdOf<TypeConfig>>>,
    },
    HigherVote(VoteOf<TypeConfig>),
}

impl From<AppendResult<TypeConfig>> for WireAppendResult {
    fn from(res: AppendResult<TypeConfig>) -> Self {
        match res {
            Ok(last) => Self::Done(last),
            Err(AppendError::Conflict { log_id, hint }) => Self::Conflict {
                log_id,
                hint: hint.map(|h| h.log_ids),
            },
            Err(AppendError::HigherVote(vote)) => Self::HigherVote(vote),
        }
    }
}

impl From<WireAppendResult> for AppendResult<TypeConfig> {
    fn from(wire: WireAppendResult) -> Self {
        match wire {
            WireAppendResult::Done(last) => Ok(last),
            WireAppendResult::Conflict { log_id, hint } => Err(AppendError::Conflict {
                log_id,
                hint: hint.map(ConflictHint::new),
            }),
            WireAppendResult::HigherVote(vote) => Err(AppendError::HigherVote(vote)),
        }
    }
}
