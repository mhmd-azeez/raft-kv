use std::collections::HashMap;
use std::ops::{Bound, RangeBounds};
use std::sync::{Arc, Mutex};
use std::{fmt::Debug, io, path::Path};

use fjall::{Database, Keyspace, KeyspaceCreateOptions, OwnedWriteBatch, PersistMode, Readable};
use futures_util::TryStreamExt;
use openraft::storage::{
    EntryResponder, IOFlushed, RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine,
};
use openraft::type_config::alias::{
    EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
};
use openraft::{
    EntryPayload, LogState, OptionalSend, RaftLogReader, Snapshot, SnapshotMeta, StoredMembership,
};
use serde::{Serialize, de::DeserializeOwned};

use crate::types::{ByteBuf, Command, Response, TypeConfig, cbor_decode, cbor_encode};

pub const MAX_KEY_LEN: usize = u16::MAX as usize;
const KEY_FORMAT_VERSION: &[u8] = b"format_version";
const FORMAT_VERSION: &[u8] = b"raft-kv-cbor-v1";
const KEY_VOTE: &[u8] = b"vote";
const KEY_PURGED: &[u8] = b"purged";
const KEY_LAST_APPLIED: &[u8] = b"last_applied";
const KEY_LAST_MEMBERSHIP: &[u8] = b"last_membership";

pub type KvPairs = Arc<Vec<(ByteBuf, ByteBuf)>>;

fn read_meta<T: DeserializeOwned>(ks: &Keyspace, key: &[u8]) -> io::Result<Option<T>> {
    ks.get(key)
        .map_err(io::Error::other)?
        .map(|raw| cbor_decode(&raw))
        .transpose()
}

/// Runs synchronous `fjall` disk I/O off Tokio async worker threads.
async fn run_disk<T: Send + 'static>(
    f: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(io::Error::other)?
}

/// Durable `fjall`-backed Raft log + KV state machine sharing one database.
#[derive(Clone)]
pub struct Store {
    db: Database,
    entries: Keyspace,
    kv: Keyspace,
    meta: Keyspace,
    snap: Arc<Mutex<Option<SnapshotOf<TypeConfig, KvPairs>>>>,
}

pub fn open_storage(dir: &Path) -> io::Result<(Store, Store)> {
    let db = Database::builder(dir)
        .cache_size(16 << 20)
        .max_journaling_size(64 << 20)
        .open()
        .map_err(io::Error::other)?;
    let opts = || KeyspaceCreateOptions::default().max_memtable_size(8 << 20);
    let entries = db.keyspace("entries", opts).map_err(io::Error::other)?;
    let kv = db.keyspace("kv", opts).map_err(io::Error::other)?;
    let meta = db.keyspace("meta", opts).map_err(io::Error::other)?;

    match meta.get(KEY_FORMAT_VERSION).map_err(io::Error::other)? {
        Some(v) if v.as_ref() == FORMAT_VERSION => {}
        Some(v) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "unsupported storage format '{}', expected '{}'",
                    String::from_utf8_lossy(&v),
                    String::from_utf8_lossy(FORMAT_VERSION),
                ),
            ));
        }
        None => {
            let empty = meta.is_empty().map_err(io::Error::other)?
                && entries.is_empty().map_err(io::Error::other)?
                && kv.is_empty().map_err(io::Error::other)?;
            if !empty {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "incompatible legacy storage format (missing format_version); wipe data-dir to recreate",
                ));
            }
            let mut b = db.batch().durability(Some(PersistMode::SyncAll));
            b.insert(&meta, KEY_FORMAT_VERSION, FORMAT_VERSION);
            b.commit().map_err(io::Error::other)?;
        }
    }

    let store = Store {
        entries,
        kv,
        meta,
        db,
        snap: Arc::new(Mutex::new(None)),
    };
    Ok((store.clone(), store))
}

impl Store {
    pub async fn get(&self, key: Vec<u8>) -> io::Result<Option<Vec<u8>>> {
        let kv = self.kv.clone();
        run_disk(move || Ok(kv.get(&key).map_err(io::Error::other)?.map(|b| b.to_vec()))).await
    }

    async fn read<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Self) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let s = self.clone();
        run_disk(move || f(&s)).await
    }

    async fn write_sync<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Self, &mut OwnedWriteBatch) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let s = self.clone();
        run_disk(move || {
            let mut b = s.db.batch().durability(Some(PersistMode::SyncAll));
            let out = f(&s, &mut b)?;
            b.commit().map_err(io::Error::other)?;
            Ok(out)
        })
        .await
    }

    async fn put_meta<T: Serialize>(&self, key: &'static [u8], value: &T) -> io::Result<()> {
        let bytes = cbor_encode(value)?;
        self.write_sync(move |s, b| {
            b.insert(&s.meta, key, bytes);
            Ok(())
        })
        .await
    }
}

impl RaftLogReader<TypeConfig> for Store {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<EntryOf<TypeConfig>>> {
        let start = match range.start_bound() {
            Bound::Included(&i) => i,
            Bound::Excluded(&i) => match i.checked_add(1) {
                Some(n) => n,
                None => return Ok(Vec::new()),
            },
            Bound::Unbounded => 0,
        };
        let end = range.end_bound().cloned();
        self.read(move |s| {
            let mut out = Vec::new();
            for g in s.entries.range(start.to_be_bytes()..) {
                let e: EntryOf<TypeConfig> = cbor_decode(&g.value().map_err(io::Error::other)?)?;
                let past = match end {
                    Bound::Included(hi) => e.log_id.index > hi,
                    Bound::Excluded(hi) => e.log_id.index >= hi,
                    Bound::Unbounded => false,
                };
                if past {
                    break;
                }
                out.push(e);
            }
            Ok(out)
        })
        .await
    }

    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<TypeConfig>>> {
        self.read(|s| read_meta(&s.meta, KEY_VOTE)).await
    }
}

impl RaftLogStorage<TypeConfig> for Store {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<TypeConfig>> {
        self.read(|s| {
            let snap = s.db.snapshot();
            let last_purged_log_id = snap
                .get(&s.meta, KEY_PURGED)
                .map_err(io::Error::other)?
                .map(|r| cbor_decode(&r))
                .transpose()?;
            let last_entry = match snap.last_key_value(&s.entries) {
                Some(g) => Some(
                    cbor_decode::<EntryOf<TypeConfig>>(&g.value().map_err(io::Error::other)?)?
                        .log_id,
                ),
                None => None,
            };
            Ok(LogState {
                last_purged_log_id,
                last_log_id: last_entry.or(last_purged_log_id),
            })
        })
        .await
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<TypeConfig>) -> io::Result<()> {
        self.put_meta(KEY_VOTE, vote).await
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> io::Result<()>
    where
        I: IntoIterator<Item = EntryOf<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let encoded: Vec<_> = entries
            .into_iter()
            .map(|e| Ok((e.log_id.index.to_be_bytes(), cbor_encode(&e)?)))
            .collect::<io::Result<_>>()?;
        self.write_sync(move |s, b| {
            for (k, v) in encoded {
                b.insert(&s.entries, k, v);
            }
            Ok(())
        })
        .await?;
        callback.io_completed(Ok(())); // Signal OpenRaft strictly after `SyncAll`.
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogIdOf<TypeConfig>>) -> io::Result<()> {
        let from = match last_log_id {
            None => 0,
            Some(id) => match id.index.checked_add(1) {
                Some(n) => n,
                None => return Ok(()),
            },
        };
        self.write_sync(move |s, b| {
            for g in s.entries.range(from.to_be_bytes()..) {
                b.remove(&s.entries, g.key().map_err(io::Error::other)?);
            }
            Ok(())
        })
        .await
    }

    async fn purge(&mut self, log_id: LogIdOf<TypeConfig>) -> io::Result<()> {
        let val = cbor_encode(&log_id)?;
        self.write_sync(move |s, b| {
            b.insert(&s.meta, KEY_PURGED, val);
            for g in s.entries.range(..=log_id.index.to_be_bytes()) {
                b.remove(&s.entries, g.key().map_err(io::Error::other)?);
            }
            Ok(())
        })
        .await
    }
}

impl RaftSnapshotBuilder<TypeConfig> for Store {
    type SnapshotData = KvPairs;

    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<TypeConfig, KvPairs>> {
        let built = self
            .read(|s| {
                let snap = s.db.snapshot(); // MVCC snapshot: consistent without blocking applies.
                let last_log_id = snap
                    .get(&s.meta, KEY_LAST_APPLIED)
                    .map_err(io::Error::other)?
                    .map(|r| cbor_decode(&r))
                    .transpose()?;
                let last_membership = snap
                    .get(&s.meta, KEY_LAST_MEMBERSHIP)
                    .map_err(io::Error::other)?
                    .map(|r| cbor_decode(&r))
                    .transpose()?
                    .unwrap_or_default();
                let mut pairs = Vec::new();
                for g in snap.iter(&s.kv) {
                    let (k, v) = g.into_inner().map_err(io::Error::other)?;
                    pairs.push((ByteBuf::from(k.to_vec()), ByteBuf::from(v.to_vec())));
                }
                Ok(Snapshot {
                    meta: SnapshotMeta {
                        last_log_id,
                        last_membership,
                    },
                    snapshot: Arc::new(pairs),
                })
            })
            .await?;
        let mut cur = self.snap.lock().expect("snapshot lock");
        if cur
            .as_ref()
            .is_none_or(|prev| built.meta.last_log_id >= prev.meta.last_log_id)
        {
            *cur = Some(built.clone());
        }
        Ok(built)
    }
}

impl RaftStateMachine<TypeConfig> for Store {
    type SnapshotData = KvPairs;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> io::Result<(Option<LogIdOf<TypeConfig>>, StoredMembershipOf<TypeConfig>)> {
        self.read(|s| {
            Ok((
                read_meta(&s.meta, KEY_LAST_APPLIED)?,
                read_meta(&s.meta, KEY_LAST_MEMBERSHIP)?.unwrap_or_default(),
            ))
        })
        .await
    }

    async fn apply<Strm>(&mut self, entries: Strm) -> io::Result<()>
    where
        Strm: futures_util::Stream<Item = io::Result<EntryResponder<TypeConfig>>>
            + Unpin
            + OptionalSend,
    {
        let items: Vec<_> = entries.try_collect().await?;
        if items.is_empty() {
            return Ok(());
        }
        let (entries_only, responders): (Vec<_>, Vec<_>) = items.into_iter().unzip();
        let responses = self
            .write_sync(move |s, b| {
                let mut seen: HashMap<Vec<u8>, bool> = HashMap::new();
                let mut out = Vec::with_capacity(entries_only.len());
                let (mut last_applied, mut last_membership) = (None, None);
                for entry in entries_only {
                    last_applied = Some(entry.log_id);
                    out.push(match entry.payload {
                        EntryPayload::Blank => Response::Ok,
                        EntryPayload::Normal(Command::Set { key, value }) => {
                            b.insert(&s.kv, key.as_slice(), value.as_slice());
                            seen.insert(key.into_vec(), true);
                            Response::Ok
                        }
                        EntryPayload::Normal(Command::Delete { keys }) => {
                            let mut n = 0u64;
                            for key in keys {
                                let existed = match seen.get(key.as_slice()) {
                                    Some(&p) => p,
                                    None => {
                                        s.kv.contains_key(key.as_slice())
                                            .map_err(io::Error::other)?
                                    }
                                };
                                n += u64::from(existed);
                                b.remove(&s.kv, key.as_slice());
                                seen.insert(key.into_vec(), false);
                            }
                            Response::Deleted(n)
                        }
                        EntryPayload::Membership(m) => {
                            last_membership = Some(StoredMembership::new(Some(entry.log_id), m));
                            Response::Ok
                        }
                    });
                }
                if let Some(id) = last_applied {
                    b.insert(&s.meta, KEY_LAST_APPLIED, cbor_encode(&id)?);
                }
                if let Some(ref m) = last_membership {
                    b.insert(&s.meta, KEY_LAST_MEMBERSHIP, cbor_encode(m)?);
                }
                Ok(out)
            })
            .await?;
        for (r, resp) in responders.into_iter().zip(responses) {
            if let Some(r) = r {
                r.send(resp);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<TypeConfig>,
        pairs: KvPairs,
    ) -> io::Result<()> {
        let (meta_owned, to_write) = (meta.clone(), Arc::clone(&pairs));
        self.write_sync(move |s, b| {
            for g in s.kv.iter() {
                b.remove(&s.kv, g.key().map_err(io::Error::other)?);
            }
            for (k, v) in to_write.iter() {
                b.insert(&s.kv, k.as_slice(), v.as_slice());
            }
            match meta_owned.last_log_id {
                Some(id) => b.insert(&s.meta, KEY_LAST_APPLIED, cbor_encode(&id)?),
                None => b.remove(&s.meta, KEY_LAST_APPLIED),
            }
            b.insert(
                &s.meta,
                KEY_LAST_MEMBERSHIP,
                cbor_encode(&meta_owned.last_membership)?,
            );
            Ok(())
        })
        .await?;
        *self.snap.lock().expect("snapshot lock") = Some(Snapshot {
            meta: meta.clone(),
            snapshot: pairs,
        });
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> io::Result<Option<SnapshotOf<TypeConfig, KvPairs>>> {
        Ok(self.snap.lock().expect("snapshot lock").clone())
    }
}
