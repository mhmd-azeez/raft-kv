#![allow(clippy::unwrap_used)]

mod common;

use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use futures_util::future::join_all;
use openraft::async_runtime::WatchReceiver;

use common::{Reply, RespClient, TestCluster};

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
    fn is_required(self) -> bool {
        matches!(
            self.kind,
            OpKind::SetOk(_) | OpKind::DelOk(_) | OpKind::GetOk(_)
        )
    }

    fn apply(self, state: Option<u64>) -> Option<Option<u64>> {
        match self.kind {
            OpKind::SetOk(v) | OpKind::SetUncertain(v) => Some(Some(v)),
            OpKind::DelOk(n) => (n == u64::from(state.is_some())).then_some(None),
            OpKind::DelUncertain => Some(None),
            OpKind::GetOk(observed) => (observed == state).then_some(state),
        }
    }
}

fn set_bits(mut mask: u128) -> impl Iterator<Item = usize> {
    std::iter::from_fn(move || {
        if mask == 0 {
            return None;
        }
        let idx = mask.trailing_zeros() as usize;
        mask &= mask - 1;
        Some(idx)
    })
}

fn is_linearizable(ops: &[Op]) -> bool {
    assert!(ops.len() <= 128, "history exceeds 128-op bitset");
    let all: u128 = (0..ops.len()).fold(0, |m, i| m | (1 << i));
    let req: u128 = ops
        .iter()
        .enumerate()
        .filter(|(_, op)| op.is_required())
        .fold(0, |m, (i, _)| m | (1 << i));

    fn search(
        ops: &[Op],
        rem: u128,
        req: u128,
        state: Option<u64>,
        seen: &mut HashSet<(u128, Option<u64>)>,
    ) -> bool {
        let req_left = rem & req;
        if req_left == 0 {
            return true;
        }
        if !seen.insert((rem, state)) {
            return false;
        }
        let min_complete = set_bits(req_left).map(|i| ops[i].complete).min().unwrap();
        for idx in set_bits(req_left).chain(set_bits(rem & !req)) {
            let op = ops[idx];
            if op.invoke <= min_complete
                && let Some(next) = op.apply(state)
                && search(ops, rem & !(1 << idx), req, next, seen)
            {
                return true;
            }
        }
        false
    }

    search(ops, all, req, None, &mut HashSet::new())
}

#[test]
fn linearizability_checker_accepts_valid_and_rejects_stale_reads() {
    let op = |invoke, complete, kind| Op {
        invoke,
        complete,
        kind,
    };
    assert!(is_linearizable(&[
        op(1, 4, OpKind::SetOk(1)),
        op(2, 6, OpKind::SetOk(2)),
        op(3, 5, OpKind::GetOk(Some(1))),
        op(7, 8, OpKind::GetOk(Some(2))),
    ]));
    assert!(!is_linearizable(&[
        op(1, 2, OpKind::SetOk(1)),
        op(3, 4, OpKind::SetOk(2)),
        op(5, 6, OpKind::GetOk(Some(1))), // stale read
    ]));
    assert!(is_linearizable(&[
        op(1, u64::MAX, OpKind::SetUncertain(9)),
        op(3, 4, OpKind::GetOk(Some(9))),
    ]));
}

// ---------------------------------------------------------------------------
// Chaos test: zero Arcs — borrows stack state via tokio::join! + join_all
// ---------------------------------------------------------------------------

const NUM_KEYS: usize = 4;

async fn send_cmd(addr: SocketAddr, args: &[&[u8]]) -> Option<Reply> {
    let fut = async { RespClient::connect(addr).await?.cmd(args).await };
    tokio::time::timeout(Duration::from_secs(2), fut)
        .await
        .ok()
        .and_then(Result::ok)
}

async fn run_worker(
    id: u64,
    addrs: &[SocketAddr],
    stop: &AtomicBool,
    clock: &AtomicU64,
    next_ver: &AtomicU64,
) -> Vec<(usize, Op)> {
    let mut rng = fastrand::Rng::with_seed(0x1337_0000 + id * 97 + 1);
    let mut local = Vec::new();

    for _ in 0..25 {
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let key_idx = rng.usize(0..NUM_KEYS);
        let key = format!("k{key_idx}");
        let addr = addrs[rng.usize(0..addrs.len())];
        let invoke = clock.fetch_add(1, Ordering::SeqCst);

        let maybe_op = match rng.usize(0..10) {
            0..=4 => {
                let ver = next_ver.fetch_add(1, Ordering::SeqCst);
                let reply =
                    send_cmd(addr, &[b"SET", key.as_bytes(), ver.to_string().as_bytes()]).await;
                let complete = clock.fetch_add(1, Ordering::SeqCst);
                match reply {
                    Some(Reply::Simple(s)) if s == "OK" => Some(Op {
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
            5..=8 => {
                let reply = send_cmd(addr, &[b"GET", key.as_bytes()]).await;
                let complete = clock.fetch_add(1, Ordering::SeqCst);
                match reply {
                    Some(Reply::Bulk(opt)) => {
                        let v = opt.map(|b| std::str::from_utf8(&b).unwrap().parse().unwrap());
                        Some(Op {
                            invoke,
                            complete,
                            kind: OpKind::GetOk(v),
                        })
                    }
                    _ => None,
                }
            }
            _ => {
                let reply = send_cmd(addr, &[b"DEL", key.as_bytes()]).await;
                let complete = clock.fetch_add(1, Ordering::SeqCst);
                match reply {
                    Some(Reply::Integer(n)) => Some(Op {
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

        if let Some(op) = maybe_op {
            local.push((key_idx, op));
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    local
}

async fn run_nemesis(cluster: &mut TestCluster, stop: &AtomicBool) {
    let mut rng = fastrand::Rng::with_seed(0xbaad_f00d_0042);
    for round in 0..4u32 {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let victim = rng.u64(1..=3);
        if round % 2 == 0 {
            cluster.partition.isolate(victim);
            tokio::time::sleep(Duration::from_millis(350)).await;
            cluster.partition.heal(victim);
        } else {
            let cfg = cluster.stop(victim).await;
            tokio::time::sleep(Duration::from_millis(120)).await;
            cluster.restart(cfg).await;
        }
    }
    stop.store(true, Ordering::Relaxed);
}

#[tokio::test]
async fn chaos_concurrent_faults_preserve_linearizability_and_convergence() {
    let mut cluster = TestCluster::start(20, 28_000).await;
    let addrs: Vec<SocketAddr> = cluster.nodes.values().map(|r| r.cfg.listen_resp).collect();
    let (stop, clock, next_ver) = (AtomicBool::new(false), AtomicU64::new(1), AtomicU64::new(1));

    // Run 4 concurrent clients alongside the fault-injecting nemesis.
    let workers = (0..4).map(|id| run_worker(id, &addrs, &stop, &clock, &next_ver));
    let ((), per_worker) = tokio::join!(run_nemesis(&mut cluster, &stop), join_all(workers));

    let mut history: BTreeMap<usize, Vec<Op>> = BTreeMap::new();
    for (key_idx, op) in per_worker.into_iter().flatten() {
        history.entry(key_idx).or_default().push(op);
    }

    // Heal partitions and wait for all 3 nodes to apply up to the leader's index.
    for id in 1..=3 {
        cluster.partition.heal(id);
    }
    let leader_id = cluster.wait_leader(None).await;
    let target = cluster.nodes[&leader_id]
        .node
        .raft
        .metrics()
        .borrow_watched()
        .last_applied
        .map_or(0, |id| id.index);
    let deadline = Instant::now() + Duration::from_secs(8);
    while cluster.nodes.values().any(|r| {
        r.node
            .raft
            .metrics()
            .borrow_watched()
            .last_applied
            .map_or(0, |id| id.index)
            < target
    }) {
        assert!(Instant::now() < deadline, "cluster failed to converge");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Final linearizable reads + exact linearizability + disk convergence check.
    let leader_addr = cluster.nodes[&leader_id].cfg.listen_resp;
    let mut completed = 0;
    for key_idx in 0..NUM_KEYS {
        let key = format!("k{key_idx}");
        let invoke = clock.fetch_add(1, Ordering::SeqCst);
        let Reply::Bulk(opt) = send_cmd(leader_addr, &[b"GET", key.as_bytes()])
            .await
            .unwrap()
        else {
            panic!("unexpected final GET reply for {key}");
        };
        let complete = clock.fetch_add(1, Ordering::SeqCst);
        let observed = opt
            .as_ref()
            .map(|b| std::str::from_utf8(b).unwrap().parse().unwrap());

        let ops = history.entry(key_idx).or_default();
        ops.push(Op {
            invoke,
            complete,
            kind: OpKind::GetOk(observed),
        });
        completed += ops.iter().filter(|o| o.is_required()).count();
        assert!(
            is_linearizable(ops),
            "LINEARIZABILITY VIOLATION on {key}: {ops:#?}"
        );

        for (&id, r) in &cluster.nodes {
            assert_eq!(
                r.node.sm.get(key.as_bytes().to_vec()).await.unwrap(),
                opt,
                "node {id} diverged on {key}"
            );
        }
    }
    assert!(completed >= 20, "only completed {completed} ops");
    cluster.shutdown_all().await;
}
