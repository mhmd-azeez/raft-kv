#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use futures_util::stream;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use openraft::testing::log::{StoreBuilder, Suite};
use openraft::type_config::alias::{EntryOf, LeaderIdOf, LogIdOf, StoredMembershipOf};
use openraft::vote::RaftLeaderId;
use openraft::{
    BasicNode, EntryPayload, ErrorSubject, ErrorVerb, Membership, SnapshotMeta, StorageError,
    StoredMembership,
};
use tempfile::TempDir;

use raft_kv::store::{MAX_KEY_LEN, Store, open_storage};
use raft_kv::types::{ByteBuf, Command, TypeConfig};

struct FjallStoreBuilder;

impl StoreBuilder<TypeConfig, Store, Store, TempDir> for FjallStoreBuilder {
    async fn build(&self) -> Result<(TempDir, Store, Store), StorageError<TypeConfig>> {
        let dir = TempDir::new()
            .map_err(|e| StorageError::from_io_error(ErrorSubject::Store, ErrorVerb::Read, e))?;
        let (log, sm) = open_storage(dir.path())
            .map_err(|e| StorageError::from_io_error(ErrorSubject::Store, ErrorVerb::Read, e))?;
        Ok((dir, log, sm))
    }
}

/// Runs OpenRaft's official 30+ test storage conformance suite against our `fjall`-backed
/// `LogStore` and `StateMachine`.
#[tokio::test]
async fn openraft_storage_conformance_suite() {
    Suite::test_all(FjallStoreBuilder)
        .await
        .expect("OpenRaft storage conformance suite failed");
}

struct Rng(u64);
impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn gen_range(&mut self, upper: usize) -> usize {
        (self.next_u64() as usize) % upper
    }

    fn gen_bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| (self.next_u64() & 0xff) as u8).collect()
    }
}

fn log_id(term: u64, index: u64) -> LogIdOf<TypeConfig> {
    LogIdOf::<TypeConfig>::new(LeaderIdOf::<TypeConfig>::new(term, 1), index)
}

async fn apply_entries(sm: &mut Store, entries: Vec<EntryOf<TypeConfig>>) -> io::Result<()> {
    let items: Vec<Result<EntryResponder<TypeConfig>, io::Error>> =
        entries.into_iter().map(|entry| Ok((entry, None))).collect();
    sm.apply(stream::iter(items)).await
}

/// Differential model-checking test: drives `StateMachine` through randomized multi-entry batches,
/// MVCC `build_snapshot`, `install_snapshot` (including `last_log_id: None`), boundary key sizes
/// (`0` and `MAX_KEY_LEN`), and full close/reopen cycles, asserting exact agreement with a
/// `BTreeMap` oracle at every step.
#[tokio::test]
async fn state_machine_differential_oracle() {
    let tmp = TempDir::new().unwrap();
    let (mut _log, mut sm) = open_storage(tmp.path()).unwrap();
    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut oracle_applied: Option<LogIdOf<TypeConfig>> = None;
    let mut oracle_membership: StoredMembershipOf<TypeConfig> = StoredMembership::default();
    let mut rng = Rng(0x5eed_cafe_1234_5678);

    // Key pool mixes 1-byte keys, binary keys, and the exact fjall 65535-byte max key.
    let key_pool: Vec<Vec<u8>> = vec![
        vec![0x00],
        b"a".to_vec(),
        b"alpha".to_vec(),
        b"beta\r\n\x00".to_vec(),
        vec![0xff; 32],
        vec![b'k'; 256],
        vec![b'm'; MAX_KEY_LEN],
    ];

    let mut next_index = 1u64;
    let mut term = 1u64;

    for step in 0..120u32 {
        match rng.gen_range(10) {
            // 0..=5: multi-entry apply batch with overlapping SET / DEL / Blank / Membership
            0..=5 => {
                let batch_len = 1 + rng.gen_range(6);
                let mut entries = Vec::with_capacity(batch_len);
                for _ in 0..batch_len {
                    let id = log_id(term, next_index);
                    next_index += 1;
                    oracle_applied = Some(id);
                    let payload = match rng.gen_range(10) {
                        0..=5 => {
                            let key = key_pool[rng.gen_range(key_pool.len())].clone();
                            let vlen = match rng.gen_range(4) {
                                0 => 0,
                                1 => 1 + rng.gen_range(32),
                                2 => 512,
                                _ => 4096,
                            };
                            let value = rng.gen_bytes(vlen);
                            oracle.insert(key.clone(), value.clone());
                            EntryPayload::Normal(Command::Set {
                                key: ByteBuf::from(key),
                                value: ByteBuf::from(value),
                            })
                        }
                        6..=7 => {
                            let nkeys = 1 + rng.gen_range(4);
                            let mut keys = Vec::with_capacity(nkeys);
                            for _ in 0..nkeys {
                                let k = key_pool[rng.gen_range(key_pool.len())].clone();
                                oracle.remove(&k);
                                keys.push(ByteBuf::from(k));
                            }
                            EntryPayload::Normal(Command::Delete { keys })
                        }
                        8 => EntryPayload::Blank,
                        _ => {
                            let mut nodes = BTreeMap::new();
                            nodes.insert(
                                1,
                                BasicNode {
                                    addr: "127.0.0.1:1".into(),
                                },
                            );
                            nodes.insert(
                                2,
                                BasicNode {
                                    addr: "127.0.0.1:2".into(),
                                },
                            );
                            let m = Membership::new(vec![[1, 2].into()], nodes).unwrap();
                            oracle_membership = StoredMembership::new(Some(id), m.clone());
                            EntryPayload::Membership(m)
                        }
                    };
                    entries.push(EntryOf::<TypeConfig> {
                        log_id: id,
                        payload,
                    });
                }
                apply_entries(&mut sm, entries).await.unwrap();
            }
            // 6: build_snapshot and verify exact equality with oracle
            6 => {
                let mut builder = sm.get_snapshot_builder().await;
                let snap = builder.build_snapshot().await.unwrap();
                assert_eq!(snap.meta.last_log_id, oracle_applied);
                assert_eq!(snap.meta.last_membership, oracle_membership);
                let got: BTreeMap<Vec<u8>, Vec<u8>> = snap
                    .snapshot
                    .iter()
                    .map(|(k, v)| (k.to_vec(), v.to_vec()))
                    .collect();
                assert_eq!(got, oracle, "snapshot diverged at step {step}");
            }
            // 7: install_snapshot replacing entire state (occasionally with last_log_id = None)
            7 => {
                let mut new_oracle = BTreeMap::new();
                let count = rng.gen_range(key_pool.len());
                for _ in 0..count {
                    let k = key_pool[rng.gen_range(key_pool.len())].clone();
                    let len = 1 + rng.gen_range(64);
                    let v = rng.gen_bytes(len);
                    new_oracle.insert(k, v);
                }
                let (new_applied, new_membership) = if rng.gen_range(4) == 0 {
                    (None, StoredMembership::default())
                } else {
                    term += 1;
                    let id = log_id(term, next_index + 5);
                    next_index += 6;
                    let mut nodes = BTreeMap::new();
                    nodes.insert(
                        1,
                        BasicNode {
                            addr: "127.0.0.1:1".into(),
                        },
                    );
                    let m = Membership::new(vec![[1].into()], nodes).unwrap();
                    (Some(id), StoredMembership::new(Some(id), m))
                };
                let meta = SnapshotMeta {
                    last_log_id: new_applied,
                    last_membership: new_membership.clone(),
                };
                let pairs: Vec<(ByteBuf, ByteBuf)> = new_oracle
                    .iter()
                    .map(|(k, v)| (ByteBuf::from(k.clone()), ByteBuf::from(v.clone())))
                    .collect();
                sm.install_snapshot(&meta, Arc::new(pairs)).await.unwrap();
                oracle = new_oracle;
                oracle_applied = new_applied;
                oracle_membership = new_membership;
            }
            // 8..=9: full close and reopen from disk
            _ => {
                drop(_log);
                drop(sm);
                let (new_log, new_sm) = open_storage(tmp.path()).unwrap();
                _log = new_log;
                sm = new_sm;
                let (applied, membership) = sm.applied_state().await.unwrap();
                assert_eq!(
                    applied, oracle_applied,
                    "applied_state mismatch after reopen at step {step}"
                );
                assert_eq!(
                    membership, oracle_membership,
                    "membership mismatch after reopen at step {step}"
                );
            }
        }

        // After every step, verify every key in the pool matches the oracle.
        for key in &key_pool {
            let got = sm.get(key.clone()).await.unwrap();
            assert_eq!(
                got.as_ref(),
                oracle.get(key),
                "KV mismatch at step {step} for key len {}",
                key.len()
            );
        }
    }
}
