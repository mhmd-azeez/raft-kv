#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use futures_util::stream;
use openraft::impls::Vote;
use openraft::storage::{IOFlushed, RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine};
use openraft::testing::log::{StoreBuilder, Suite};
use openraft::type_config::alias::{EntryOf, LeaderIdOf, LogIdOf, StoredMembershipOf};
use openraft::vote::RaftLeaderId;
use openraft::{
    BasicNode, EntryPayload, ErrorSubject, ErrorVerb, Membership, RaftLogReader, SnapshotMeta,
    StorageError, StoredMembership,
};
use proptest::prelude::*;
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

/// Runs OpenRaft's built-in 30+ test storage conformance suite against our `fjall` `Store`.
#[tokio::test]
async fn openraft_storage_conformance_suite() {
    Suite::test_all(FjallStoreBuilder)
        .await
        .expect("OpenRaft storage conformance suite failed");
}

#[derive(Debug, Clone)]
enum EntryOp {
    Set(usize, Vec<u8>),
    Delete(Vec<usize>),
    Blank,
    Membership,
}

#[derive(Debug, Clone)]
enum Action {
    Apply(Vec<EntryOp>),
    CheckSnapshot,
    InstallSnapshot {
        pairs: Vec<(usize, Vec<u8>)>,
        empty_log_id: bool,
    },
    Reopen,
}

fn arb_entry(num_keys: usize) -> impl Strategy<Value = EntryOp> {
    let key_idx = 0..num_keys;
    let val = prop::collection::vec(any::<u8>(), 0..64);
    prop_oneof![
        4 => (key_idx.clone(), val).prop_map(|(k, v)| EntryOp::Set(k, v)),
        2 => prop::collection::vec(key_idx, 1..4).prop_map(EntryOp::Delete),
        1 => Just(EntryOp::Blank),
        1 => Just(EntryOp::Membership),
    ]
}

fn arb_action(num_keys: usize) -> impl Strategy<Value = Action> {
    let key_idx = 0..num_keys;
    let val = prop::collection::vec(any::<u8>(), 0..64);
    prop_oneof![
        6 => prop::collection::vec(arb_entry(num_keys), 1..6).prop_map(Action::Apply),
        1 => Just(Action::CheckSnapshot),
        1 => (prop::collection::vec((key_idx, val), 0..4), any::<bool>())
            .prop_map(|(pairs, empty_log_id)| Action::InstallSnapshot { pairs, empty_log_id }),
        1 => Just(Action::Reopen),
    ]
}

fn make_membership(ids: &[u64]) -> Membership<u64, BasicNode> {
    let nodes: BTreeMap<_, _> = ids
        .iter()
        .map(|&id| {
            (
                id,
                BasicNode {
                    addr: format!("127.0.0.1:{id}"),
                },
            )
        })
        .collect();
    Membership::new(vec![ids.iter().copied().collect()], nodes).unwrap()
}

fn log_id(term: u64, index: u64) -> LogIdOf<TypeConfig> {
    LogIdOf::<TypeConfig>::new(LeaderIdOf::<TypeConfig>::new(term, 1), index)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(10))]

    /// Property test: any sequence of applies, snapshots, snapshot installs, and disk reopens
    /// leaves `Store` matching a plain `BTreeMap` oracle (auto-shrunk by proptest on failure).
    #[test]
    fn state_machine_matches_btreemap_oracle(actions in prop::collection::vec(arb_action(5), 1..25)) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let keys: Vec<Vec<u8>> = vec![
                vec![0x00],
                b"alpha".to_vec(),
                b"beta\r\n\x00".to_vec(),
                vec![0xff; 32],
                vec![b'm'; MAX_KEY_LEN],
            ];
            let tmp = TempDir::new().unwrap();
            let (mut log, mut sm) = open_storage(tmp.path()).unwrap();
            let mut kv: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            let mut applied: Option<LogIdOf<TypeConfig>> = None;
            let mut membership: StoredMembershipOf<TypeConfig> = StoredMembership::default();
            let (mut term, mut next_idx) = (1u64, 1u64);

            for action in actions {
                match action {
                    Action::Apply(ops) => {
                        let items: Vec<_> = ops
                            .into_iter()
                            .map(|op| {
                                let id = log_id(term, next_idx);
                                next_idx += 1;
                                applied = Some(id);
                                let payload = match op {
                                    EntryOp::Set(ki, v) => {
                                        kv.insert(keys[ki].clone(), v.clone());
                                        EntryPayload::Normal(Command::Set {
                                            key: ByteBuf::from(keys[ki].clone()),
                                            value: ByteBuf::from(v),
                                        })
                                    }
                                    EntryOp::Delete(kis) => {
                                        let del = kis
                                            .into_iter()
                                            .map(|ki| {
                                                kv.remove(&keys[ki]);
                                                ByteBuf::from(keys[ki].clone())
                                            })
                                            .collect();
                                        EntryPayload::Normal(Command::Delete { keys: del })
                                    }
                                    EntryOp::Blank => EntryPayload::Blank,
                                    EntryOp::Membership => {
                                        let m = make_membership(&[1, 2]);
                                        membership = StoredMembership::new(Some(id), m.clone());
                                        EntryPayload::Membership(m)
                                    }
                                };
                                Ok((EntryOf::<TypeConfig> { log_id: id, payload }, None))
                            })
                            .collect();
                        sm.apply(stream::iter(items)).await.unwrap();
                    }
                    Action::CheckSnapshot => {
                        let snap = sm.get_snapshot_builder().await.build_snapshot().await.unwrap();
                        assert_eq!(snap.meta.last_log_id, applied);
                        assert_eq!(snap.meta.last_membership, membership);
                        let got: BTreeMap<_, _> = snap.snapshot.iter().map(|(k, v)| (k.to_vec(), v.to_vec())).collect();
                        assert_eq!(got, kv);
                    }
                    Action::InstallSnapshot { pairs, empty_log_id } => {
                        let mut new_kv = BTreeMap::new();
                        for (ki, v) in pairs {
                            new_kv.insert(keys[ki].clone(), v);
                        }
                        (applied, membership) = if empty_log_id {
                            (None, StoredMembership::default())
                        } else {
                            term += 1;
                            next_idx += 5;
                            let id = log_id(term, next_idx);
                            next_idx += 1;
                            (Some(id), StoredMembership::new(Some(id), make_membership(&[1])))
                        };
                        let meta = SnapshotMeta { last_log_id: applied, last_membership: membership.clone() };
                        let snap_pairs: Vec<_> = new_kv.iter().map(|(k, v)| (ByteBuf::from(k.clone()), ByteBuf::from(v.clone()))).collect();
                        sm.install_snapshot(&meta, Arc::new(snap_pairs)).await.unwrap();
                        kv = new_kv;
                    }
                    Action::Reopen => {
                        drop((log, sm));
                        (log, sm) = open_storage(tmp.path()).unwrap();
                        assert_eq!(sm.applied_state().await.unwrap(), (applied, membership.clone()));
                    }
                }
                for k in &keys {
                    assert_eq!(sm.get(k.clone()).await.unwrap().as_ref(), kv.get(k));
                }
            }
        });
    }
}

fn copy_dir_recursive(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let target = dst.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir_recursive(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// Regenerates `tests/golden/v1` (run manually with `-- --ignored` only on intentional format bumps).
#[tokio::test]
#[ignore]
async fn regenerate_golden_v1_fixture() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden/v1");
    if dir.exists() {
        std::fs::remove_dir_all(&dir).unwrap();
    }
    let (mut log, mut sm) = open_storage(&dir).unwrap();

    log.save_vote(&Vote::new_committed(3, 1)).await.unwrap();
    let entries = vec![
        EntryOf::<TypeConfig> {
            log_id: log_id(1, 1),
            payload: EntryPayload::Membership(make_membership(&[1, 2, 3])),
        },
        EntryOf::<TypeConfig> {
            log_id: log_id(2, 2),
            payload: EntryPayload::Normal(Command::Set {
                key: ByteBuf::from(b"removed".to_vec()),
                value: ByteBuf::from(b"gone".to_vec()),
            }),
        },
        EntryOf::<TypeConfig> {
            log_id: log_id(3, 3),
            payload: EntryPayload::Normal(Command::Set {
                key: ByteBuf::from(b"hello".to_vec()),
                value: ByteBuf::from(b"world".to_vec()),
            }),
        },
        EntryOf::<TypeConfig> {
            log_id: log_id(3, 4),
            payload: EntryPayload::Normal(Command::Set {
                key: ByteBuf::from(b"bin".to_vec()),
                value: ByteBuf::from(vec![0x00, 0x01, 0xff]),
            }),
        },
        EntryOf::<TypeConfig> {
            log_id: log_id(3, 5),
            payload: EntryPayload::Normal(Command::Delete {
                keys: vec![ByteBuf::from(b"removed".to_vec())],
            }),
        },
    ];
    log.append(entries.clone(), IOFlushed::noop())
        .await
        .unwrap();
    let items: Vec<_> = entries.into_iter().map(|e| Ok((e, None))).collect();
    sm.apply(stream::iter(items)).await.unwrap();
    log.purge(log_id(2, 2)).await.unwrap();
    drop((log, sm));
    // Reopen once so fjall's journal recovery truncates the 64 MiB pre-allocated sparse tail.
    drop(open_storage(&dir).unwrap());
}

/// Opens a committed `fjall` database directory (`tests/golden/v1`) copied into a tempdir and
/// verifies every Raft metadata field, log entry, and KV value decodes identically—catching
/// accidental on-disk format breaks. Also verifies incompatible/legacy DBs fail clearly.
#[tokio::test]
async fn opens_golden_v1_fixture_and_rejects_incompatible_formats() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden/v1");
    let copy = TempDir::new().unwrap();
    copy_dir_recursive(&fixture, copy.path());

    let (mut log, mut sm) = open_storage(copy.path()).unwrap();
    assert_eq!(
        log.read_vote().await.unwrap(),
        Some(Vote::new_committed(3, 1))
    );

    let state = log.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(log_id(2, 2)));
    assert_eq!(state.last_log_id, Some(log_id(3, 5)));

    let tail = log.try_get_log_entries(3..=5).await.unwrap();
    assert_eq!(tail.len(), 3);
    assert_eq!(tail[0].log_id, log_id(3, 3));
    assert_eq!(tail[2].log_id, log_id(3, 5));

    let (applied, membership) = sm.applied_state().await.unwrap();
    assert_eq!(applied, Some(log_id(3, 5)));
    assert_eq!(
        membership,
        StoredMembership::new(Some(log_id(1, 1)), make_membership(&[1, 2, 3]))
    );
    assert_eq!(
        sm.get(b"hello".to_vec()).await.unwrap().as_deref(),
        Some(b"world".as_slice())
    );
    assert_eq!(
        sm.get(b"bin".to_vec()).await.unwrap().as_deref(),
        Some([0x00, 0x01, 0xff].as_slice())
    );
    assert_eq!(sm.get(b"removed".to_vec()).await.unwrap(), None);
    drop((log, sm));

    // Legacy DB (e.g. old JSON vote with no format_version) fails with a clear message.
    let legacy = TempDir::new().unwrap();
    {
        let db = fjall::Database::builder(legacy.path()).open().unwrap();
        let meta = db
            .keyspace("meta", fjall::KeyspaceCreateOptions::default)
            .unwrap();
        meta.insert("vote", br#"{"leader_id":{"term":1,"node_id":1}}"#)
            .unwrap();
    }
    let err = open_storage(legacy.path())
        .err()
        .expect("must reject legacy DB");
    assert!(
        err.to_string().contains("legacy storage format"),
        "got: {err}"
    );

    // Unknown future format version fails with a clear message.
    let future = TempDir::new().unwrap();
    {
        let db = fjall::Database::builder(future.path()).open().unwrap();
        let meta = db
            .keyspace("meta", fjall::KeyspaceCreateOptions::default)
            .unwrap();
        meta.insert("format_version", b"raft-kv-cbor-v999").unwrap();
    }
    let err = open_storage(future.path())
        .err()
        .expect("must reject future DB");
    assert!(
        err.to_string().contains("unsupported storage format"),
        "got: {err}"
    );
}
