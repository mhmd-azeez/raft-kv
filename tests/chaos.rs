#![allow(clippy::unwrap_used)]

mod common;

use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use openraft::BasicNode;
use openraft::async_runtime::WatchReceiver;
use tempfile::TempDir;
use tokio::sync::Mutex;

use common::{Reply, RespClient, free_addr, spawn_node, stop_node};
use raft_kv::network::Partition;
use raft_kv::server::NodeConfig;

// ---------------------------------------------------------------------------
// Exact single-key linearizability checker (Wing & Gong / Porcupine DFS)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OpKind {
    SetOk(u64),
    SetUncertain(u64),
    DelOk(u64),
    DelUncertain,
    GetOk(Option<u64>),
}

#[derive(Debug, Clone, Copy)]
struct Op {
    invoke: u64,
    complete: u64,
    kind: OpKind,
}

impl Op {
    fn is_required(&self) -> bool {
        matches!(
            self.kind,
            OpKind::SetOk(_) | OpKind::DelOk(_) | OpKind::GetOk(_)
        )
    }

    fn apply(&self, state: Option<u64>) -> Option<Option<u64>> {
        match self.kind {
            OpKind::SetOk(v) | OpKind::SetUncertain(v) => Some(Some(v)),
            OpKind::DelOk(count) => {
                let expected = u64::from(state.is_some());
                (count == expected).then_some(None)
            }
            OpKind::DelUncertain => Some(None),
            OpKind::GetOk(observed) => (observed == state).then_some(state),
        }
    }
}

/// Checks whether a single-key concurrent history is strictly linearizable.
/// Supports up to 128 operations per key using exact memoized DFS.
fn is_linearizable(ops: &[Op]) -> bool {
    assert!(ops.len() <= 128, "history exceeds u128 bitset capacity");
    let mut required_mask = 0u128;
    let mut all_mask = 0u128;
    for (i, op) in ops.iter().enumerate() {
        all_mask |= 1u128 << i;
        if op.is_required() {
            required_mask |= 1u128 << i;
        }
    }

    fn dfs(
        ops: &[Op],
        remaining: u128,
        required_mask: u128,
        state: Option<u64>,
        visited: &mut HashSet<(u128, Option<u64>)>,
    ) -> bool {
        let req_left = remaining & required_mask;
        if req_left == 0 {
            return true;
        }
        if !visited.insert((remaining, state)) {
            return false;
        }

        // Earliest completion among all remaining required ops bounds what can linearize next.
        let mut min_complete = u64::MAX;
        let mut m = req_left;
        while m != 0 {
            let idx = m.trailing_zeros() as usize;
            min_complete = min_complete.min(ops[idx].complete);
            m &= m - 1;
        }

        // Try required ops first (prunes faster), then uncertain ops that overlap `min_complete`.
        for pass_required in [true, false] {
            let mut cand = if pass_required {
                req_left
            } else {
                remaining & !required_mask
            };
            while cand != 0 {
                let idx = cand.trailing_zeros() as usize;
                cand &= cand - 1;
                let op = &ops[idx];
                if op.invoke <= min_complete
                    && let Some(next_state) = op.apply(state)
                    && dfs(
                        ops,
                        remaining & !(1u128 << idx),
                        required_mask,
                        next_state,
                        visited,
                    )
                {
                    return true;
                }
            }
        }
        false
    }

    let mut visited = HashSet::new();
    dfs(ops, all_mask, required_mask, None, &mut visited)
}

#[test]
fn linearizability_checker_accepts_valid_and_rejects_stale_reads() {
    // Concurrent SET(1) and SET(2); GET observes 1 while SET(2) is still in flight -> linearizable.
    let valid = vec![
        Op {
            invoke: 1,
            complete: 4,
            kind: OpKind::SetOk(1),
        },
        Op {
            invoke: 2,
            complete: 6,
            kind: OpKind::SetOk(2),
        },
        Op {
            invoke: 3,
            complete: 5,
            kind: OpKind::GetOk(Some(1)),
        },
        Op {
            invoke: 7,
            complete: 8,
            kind: OpKind::GetOk(Some(2)),
        },
    ];
    assert!(is_linearizable(&valid));

    // SET(1) completes, then SET(2) completes, then a subsequent GET returns stale 1 -> violation!
    let stale = vec![
        Op {
            invoke: 1,
            complete: 2,
            kind: OpKind::SetOk(1),
        },
        Op {
            invoke: 3,
            complete: 4,
            kind: OpKind::SetOk(2),
        },
        Op {
            invoke: 5,
            complete: 6,
            kind: OpKind::GetOk(Some(1)),
        },
    ];
    assert!(!is_linearizable(&stale));

    // Uncertain SET(9) may or may not have taken effect; observing 9 afterwards is valid.
    let uncertain = vec![
        Op {
            invoke: 1,
            complete: u64::MAX,
            kind: OpKind::SetUncertain(9),
        },
        Op {
            invoke: 3,
            complete: 4,
            kind: OpKind::GetOk(Some(9)),
        },
    ];
    assert!(is_linearizable(&uncertain));
}

async fn resp_roundtrip(addr: SocketAddr, args: &[&[u8]]) -> std::io::Result<Reply> {
    RespClient::connect(addr).await?.cmd(args).await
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
}

/// Mini-Jepsen randomized chaos test:
/// - 4 concurrent clients hit random nodes (leaders & followers) with SET/GET/DEL across 4 hot keys.
/// - A nemesis concurrently isolates/heals nodes and restarts leaders/followers mid-traffic.
/// - Snapshots fire frequently (`snapshot_threshold = 20`).
/// - Verifies strict per-key linearizability on the full concurrent history and 100% state
///   convergence across all 3 nodes after healing.
#[tokio::test]
async fn chaos_concurrent_faults_preserve_linearizability_and_convergence() {
    let tmp = TempDir::new().unwrap();
    let partition = Partition::default();
    let mut peers = BTreeMap::new();
    let mut resp_addrs = Vec::new();
    let mut nodes_map = BTreeMap::new();

    for id in 1..=3u64 {
        let (resp, raft) = (free_addr(28_000), free_addr(28_000));
        resp_addrs.push(resp);
        peers.insert(
            id,
            BasicNode {
                addr: raft.to_string(),
            },
        );
        let cfg = NodeConfig {
            id,
            listen_resp: resp,
            listen_raft: raft,
            advertise_raft: raft.to_string(),
            data_dir: tmp.path().join(format!("c{id}")),
            snapshot_threshold: 20,
            heartbeat_ms: 80,
            election_min_ms: 250,
            election_max_ms: 500,
        };
        nodes_map.insert(id, spawn_node(cfg, partition.clone()).await);
    }
    nodes_map[&1].node.bootstrap(peers).await.unwrap();

    // Wait for initial leader election.
    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        let has_leader = nodes_map
            .values()
            .any(|r| r.node.raft.metrics().borrow_watched().state == openraft::ServerState::Leader);
        if has_leader {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "chaos cluster never elected leader"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let nodes = Arc::new(Mutex::new(nodes_map));
    let stop = Arc::new(AtomicBool::new(false));
    let clock = Arc::new(AtomicU64::new(1));
    let next_ver = Arc::new(AtomicU64::new(1));
    let history: Arc<Mutex<BTreeMap<usize, Vec<Op>>>> = Arc::new(Mutex::new(BTreeMap::new()));
    const NUM_KEYS: usize = 4;

    // Spawn 4 concurrent client workers targeting random nodes (both leader and followers).
    let mut workers = Vec::new();
    for worker_id in 0..4u64 {
        let addrs = resp_addrs.clone();
        let stop = Arc::clone(&stop);
        let clock = Arc::clone(&clock);
        let next_ver = Arc::clone(&next_ver);
        let history = Arc::clone(&history);
        workers.push(tokio::spawn(async move {
            let mut rng = Rng(0x1337_0000 + worker_id * 97 + 1);
            let mut ops_done = 0usize;
            while !stop.load(Ordering::Relaxed) && ops_done < 25 {
                let key_idx = rng.gen_range(NUM_KEYS);
                let key = format!("k{key_idx}");
                let addr = addrs[rng.gen_range(addrs.len())];
                let action = rng.gen_range(10);

                let invoke = clock.fetch_add(1, Ordering::SeqCst);
                let op = match action {
                    // 0..=4: SET with globally unique version
                    0..=4 => {
                        let ver = next_ver.fetch_add(1, Ordering::SeqCst);
                        let val = ver.to_string();
                        let res = tokio::time::timeout(
                            Duration::from_secs(2),
                            resp_roundtrip(addr, &[b"SET", key.as_bytes(), val.as_bytes()]),
                        )
                        .await;
                        let complete = clock.fetch_add(1, Ordering::SeqCst);
                        match res {
                            Ok(Ok(Reply::Simple(s))) if s == "OK" => Some(Op {
                                invoke,
                                complete,
                                kind: OpKind::SetOk(ver),
                            }),
                            _ => Some(Op {
                                invoke,
                                complete: u64::MAX,
                                kind: OpKind::SetUncertain(ver),
                            }),
                        }
                    }
                    // 5..=8: GET
                    5..=8 => {
                        let res = tokio::time::timeout(
                            Duration::from_secs(2),
                            resp_roundtrip(addr, &[b"GET", key.as_bytes()]),
                        )
                        .await;
                        let complete = clock.fetch_add(1, Ordering::SeqCst);
                        match res {
                            Ok(Ok(Reply::Bulk(opt))) => {
                                let parsed = opt.map(|b| {
                                    std::str::from_utf8(&b).unwrap().parse::<u64>().unwrap()
                                });
                                Some(Op {
                                    invoke,
                                    complete,
                                    kind: OpKind::GetOk(parsed),
                                })
                            }
                            _ => None,
                        }
                    }
                    // 9: DEL
                    _ => {
                        let res = tokio::time::timeout(
                            Duration::from_secs(2),
                            resp_roundtrip(addr, &[b"DEL", key.as_bytes()]),
                        )
                        .await;
                        let complete = clock.fetch_add(1, Ordering::SeqCst);
                        match res {
                            Ok(Ok(Reply::Integer(n))) => Some(Op {
                                invoke,
                                complete,
                                kind: OpKind::DelOk(n as u64),
                            }),
                            _ => Some(Op {
                                invoke,
                                complete: u64::MAX,
                                kind: OpKind::DelUncertain,
                            }),
                        }
                    }
                };

                if let Some(op) = op {
                    history.lock().await.entry(key_idx).or_default().push(op);
                }
                ops_done += 1;
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        }));
    }

    // Nemesis: randomly isolate/heal a node and restart a node while clients are active.
    let nemesis = {
        let nodes = Arc::clone(&nodes);
        let partition = partition.clone();
        let stop = Arc::clone(&stop);
        tokio::spawn(async move {
            let mut rng = Rng(0xbaad_f00d_0042);
            for round in 0..4u32 {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
                let victim = 1 + (rng.gen_range(3) as u64);
                if round % 2 == 0 {
                    partition.isolate(victim);
                    tokio::time::sleep(Duration::from_millis(350)).await;
                    partition.heal(victim);
                } else {
                    let removed = nodes.lock().await.remove(&victim);
                    if let Some(r) = removed {
                        let cfg = stop_node(r).await;
                        tokio::time::sleep(Duration::from_millis(120)).await;
                        let restarted = spawn_node(cfg, partition.clone()).await;
                        nodes.lock().await.insert(victim, restarted);
                    }
                }
            }
        })
    };

    let _ = nemesis.await;
    stop.store(true, Ordering::Relaxed);
    for w in workers {
        w.await.unwrap();
    }

    // Ensure all partitions are healed and wait for cluster convergence.
    for id in 1..=3u64 {
        partition.heal(id);
    }

    let final_leader_addr = {
        let deadline = Instant::now() + Duration::from_secs(8);
        loop {
            let guard = nodes.lock().await;
            let leader = guard.values().find(|r| {
                r.node.raft.metrics().borrow_watched().state == openraft::ServerState::Leader
            });
            if let Some(l) = leader {
                let target = l
                    .node
                    .raft
                    .metrics()
                    .borrow_watched()
                    .last_applied
                    .map(|id| id.index)
                    .unwrap_or(0);
                let all_caught_up = guard.values().all(|r| {
                    let m = r.node.raft.metrics().borrow_watched().clone();
                    m.last_applied.map(|id| id.index).unwrap_or(0) >= target
                });
                if all_caught_up {
                    break l.cfg.listen_resp;
                }
            }
            drop(guard);
            assert!(
                Instant::now() < deadline,
                "cluster failed to converge after chaos"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };

    // Perform final linearizable reads and append them to the history before checking.
    let mut final_values = BTreeMap::new();
    for key_idx in 0..NUM_KEYS {
        let key = format!("k{key_idx}");
        let invoke = clock.fetch_add(1, Ordering::SeqCst);
        let reply = resp_roundtrip(final_leader_addr, &[b"GET", key.as_bytes()])
            .await
            .unwrap();
        let complete = clock.fetch_add(1, Ordering::SeqCst);
        let observed = match reply {
            Reply::Bulk(opt) => {
                opt.map(|b| std::str::from_utf8(&b).unwrap().parse::<u64>().unwrap())
            }
            other => panic!("unexpected final GET reply for {key}: {other:?}"),
        };
        final_values.insert(key_idx, observed);
        history.lock().await.entry(key_idx).or_default().push(Op {
            invoke,
            complete,
            kind: OpKind::GetOk(observed),
        });
    }

    // Verify exact linearizability for every key's full concurrent history.
    let hist = history.lock().await;
    let mut total_required_ops = 0usize;
    for key_idx in 0..NUM_KEYS {
        let ops = hist.get(&key_idx).map(Vec::as_slice).unwrap_or(&[]);
        total_required_ops += ops.iter().filter(|o| o.is_required()).count();
        assert!(
            is_linearizable(ops),
            "LINEARIZABILITY VIOLATION on k{key_idx}: {ops:#?}"
        );
    }
    assert!(
        total_required_ops >= 20,
        "expected meaningful chaos throughput, only completed {total_required_ops} ops"
    );

    // Verify all 3 nodes hold identical state on disk in fjall.
    let guard = nodes.lock().await;
    for key_idx in 0..NUM_KEYS {
        let key = format!("k{key_idx}").into_bytes();
        let expected = final_values[&key_idx].map(|v| v.to_string().into_bytes());
        for (&id, r) in guard.iter() {
            let actual = r.node.sm.get(key.clone()).await.unwrap();
            assert_eq!(
                actual, expected,
                "node {id} diverged from cluster state on k{key_idx}"
            );
        }
    }
    drop(guard);

    // Clean shutdown of all nodes.
    let mut guard = nodes.lock().await;
    let ids: Vec<u64> = guard.keys().copied().collect();
    for id in ids {
        if let Some(r) = guard.remove(&id) {
            let _ = stop_node(r).await;
        }
    }
}
