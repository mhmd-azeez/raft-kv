#![allow(clippy::unwrap_used)]

mod common;

use std::net::SocketAddr;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use openraft::async_runtime::WatchReceiver;
use openraft::type_config::alias::{SnapshotMetaOf, VoteOf};
use tempfile::TempDir;

use common::{Reply, RespClient, TestCluster, free_addr};
use raft_kv::network::{SNAPSHOT_SHA256_HEADER, encode_snapshot, http_client};
use raft_kv::types::{ByteBuf, TypeConfig};

#[tokio::test]
async fn partitioned_leader_rejects_reads_and_writes() {
    let cluster = TestCluster::start(500, 26_000).await;
    let old_leader = cluster.wait_leader(None).await;
    let mut old = RespClient::connect(cluster.nodes[&old_leader].cfg.listen_resp)
        .await
        .unwrap();
    assert_eq!(
        old.cmd(&[b"SET", b"k", b"v1"]).await.unwrap(),
        Reply::Simple("OK".into())
    );

    // Isolate old leader; the 2-node majority elects a new leader and writes v2.
    cluster.partition.isolate(old_leader);
    let new_leader = cluster.wait_leader(Some(old_leader)).await;
    let mut maj = RespClient::connect(cluster.nodes[&new_leader].cfg.listen_resp)
        .await
        .unwrap();
    assert_eq!(
        maj.cmd(&[b"SET", b"k", b"v2"]).await.unwrap(),
        Reply::Simple("OK".into())
    );

    // Isolated ex-leader must refuse both linearizable GET (never stale v1) and SET.
    let read = tokio::time::timeout(Duration::from_secs(6), old.cmd(&[b"GET", b"k"]))
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(read, Reply::Error(_)),
        "expected error, got {read:?}"
    );
    let write = tokio::time::timeout(Duration::from_secs(6), old.cmd(&[b"SET", b"k", b"bad"]))
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(write, Reply::Error(_)),
        "expected error, got {write:?}"
    );

    // Heal partition and verify convergence to v2.
    cluster.partition.heal(old_leader);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(Reply::Bulk(Some(v))) = old.cmd(&[b"GET", b"k"]).await
            && v == b"v2"
        {
            break;
        }
        assert!(Instant::now() < deadline, "failed to converge after heal");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    cluster.shutdown_all().await;
}

#[tokio::test]
async fn follower_forwarding_key_limits_and_large_binary_values() {
    let cluster = TestCluster::start(500, 26_100).await;
    let leader = cluster.wait_leader(None).await;
    let follower = (1..=3u64).find(|&id| id != leader).unwrap();

    let mut f = RespClient::connect(cluster.nodes[&follower].cfg.listen_resp)
        .await
        .unwrap();
    let mut l = RespClient::connect(cluster.nodes[&leader].cfg.listen_resp)
        .await
        .unwrap();

    // SET/GET/DEL through a follower (including 2 MiB binary value) forward cleanly.
    let big: Vec<u8> = (0..(2 * 1024 * 1024)).map(|i| (i % 251) as u8).collect();
    assert_eq!(
        f.cmd(&[b"SET", b"big", &big]).await.unwrap(),
        Reply::Simple("OK".into())
    );
    assert_eq!(
        f.cmd(&[b"GET", b"big"]).await.unwrap(),
        Reply::Bulk(Some(big.clone()))
    );
    assert_eq!(
        l.cmd(&[b"GET", b"big"]).await.unwrap(),
        Reply::Bulk(Some(big))
    );
    assert_eq!(
        f.cmd(&[b"DEL", b"big", b"absent"]).await.unwrap(),
        Reply::Integer(1)
    );
    assert_eq!(f.cmd(&[b"GET", b"big"]).await.unwrap(), Reply::Bulk(None));

    // Empty keys and >65535-byte keys must be rejected cleanly before touching fjall.
    let too_long = vec![b'k'; usize::from(u16::MAX) + 1];
    for bad in [b"".as_slice(), too_long.as_slice()] {
        assert!(matches!(
            l.cmd(&[b"SET", bad, b"v"]).await.unwrap(),
            Reply::Error(_)
        ));
        assert!(matches!(
            l.cmd(&[b"GET", bad]).await.unwrap(),
            Reply::Error(_)
        ));
        assert!(matches!(
            f.cmd(&[b"DEL", bad]).await.unwrap(),
            Reply::Error(_)
        ));
    }

    // Isolated follower fails both reads and writes, then recovers after heal.
    cluster.partition.isolate(follower);
    assert!(matches!(
        f.cmd(&[b"SET", b"iso", b"x"]).await.unwrap(),
        Reply::Error(_)
    ));
    assert!(matches!(
        f.cmd(&[b"GET", b"iso"]).await.unwrap(),
        Reply::Error(_)
    ));
    cluster.partition.heal(follower);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(Reply::Simple(s)) = f.cmd(&[b"SET", b"healed", b"ok"]).await
            && s == "OK"
        {
            break;
        }
        assert!(Instant::now() < deadline, "follower did not recover");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        l.cmd(&[b"GET", b"healed"]).await.unwrap(),
        Reply::Bulk(Some(b"ok".to_vec()))
    );
    cluster.shutdown_all().await;
}

#[tokio::test]
async fn snapshot_corrupt_rejection_and_rebuild_after_restart() {
    let mut cluster = TestCluster::start(15, 26_200).await;
    let leader = cluster.wait_leader(None).await;
    let follower = (1..=3u64).find(|&id| id != leader).unwrap();
    let other = (1..=3u64)
        .find(|&id| id != leader && id != follower)
        .unwrap();

    // Stop one follower and write past snapshot threshold so active nodes compact & purge logs.
    let stopped_follower = cluster.stop(follower).await;
    let mut c = RespClient::connect(cluster.nodes[&leader].cfg.listen_resp)
        .await
        .unwrap();
    for i in 0..30u32 {
        let (k, v) = (format!("k{i}"), format!("v{i}"));
        assert_eq!(
            c.cmd(&[b"SET", k.as_bytes(), v.as_bytes()]).await.unwrap(),
            Reply::Simple("OK".into())
        );
    }
    assert_eq!(
        c.cmd(&[b"DEL", b"k0", b"k1", b"k2"]).await.unwrap(),
        Reply::Integer(3)
    );
    let target = cluster.nodes[&leader]
        .node
        .raft
        .metrics()
        .borrow_watched()
        .last_applied
        .unwrap()
        .index;

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let ready = [leader, other].iter().all(|id| {
            let m = cluster.nodes[id]
                .node
                .raft
                .metrics()
                .borrow_watched()
                .clone();
            m.snapshot.is_some() && m.last_applied.map(|x| x.index) >= Some(target)
        });
        if ready {
            break;
        }
        assert!(Instant::now() < deadline, "active nodes never snapshotted");
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    // Corrupted SHA-256 snapshot must be rejected without touching local state.
    let vote: VoteOf<TypeConfig> = openraft::impls::Vote::new_committed(999, leader);
    let meta: SnapshotMetaOf<TypeConfig> = openraft::SnapshotMeta::default();
    let bad = encode_snapshot(
        &vote,
        &meta,
        &[(
            ByteBuf::from(b"poison".to_vec()),
            ByteBuf::from(b"bad".to_vec()),
        )],
    )
    .unwrap();
    let resp = http_client()
        .post(format!(
            "http://{}/raft/snapshot",
            cluster.peers[&other].addr
        ))
        .header(SNAPSHOT_SHA256_HEADER, "0".repeat(64))
        .body(bad)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    assert_eq!(
        cluster.nodes[&other]
            .node
            .sm
            .get(b"poison".to_vec())
            .await
            .unwrap(),
        None
    );

    // Restart both active nodes so neither holds an in-memory snapshot; the new leader must rebuild
    // a snapshot from fjall to catch up the lagging follower.
    let leader_cfg = cluster.stop(leader).await;
    let other_cfg = cluster.stop(other).await;
    cluster.restart(leader_cfg).await;
    cluster.restart(other_cfg).await;
    cluster.wait_leader(Some(follower)).await;

    cluster.restart(stopped_follower).await;
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let m = cluster.nodes[&follower]
            .node
            .raft
            .metrics()
            .borrow_watched()
            .clone();
        if m.snapshot.is_some() && m.last_applied.map(|id| id.index) >= Some(target) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "follower never caught up via rebuilt snapshot"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        cluster.nodes[&follower]
            .node
            .sm
            .get(b"k0".to_vec())
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        cluster.nodes[&follower]
            .node
            .sm
            .get(b"k29".to_vec())
            .await
            .unwrap()
            .as_deref(),
        Some(b"v29".as_slice())
    );
    cluster.shutdown_all().await;
}

struct ChildGuard(Vec<Option<Child>>);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        for c in self.0.iter_mut().flatten() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

fn spawn_bin(
    id: u64,
    resp: SocketAddr,
    raft: SocketAddr,
    dir: &Path,
    peers: &[(u64, SocketAddr)],
    bootstrap: bool,
) -> Child {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_raft-kv"));
    cmd.args([
        "--id",
        &id.to_string(),
        "--listen-resp",
        &resp.to_string(),
        "--listen-raft",
        &raft.to_string(),
        "--advertise-raft",
        &raft.to_string(),
        "--data-dir",
        dir.to_str().unwrap(),
    ]);
    if bootstrap {
        cmd.arg("--bootstrap");
        for (pid, paddr) in peers {
            cmd.args(["--peer", &format!("{pid}={paddr}")]);
        }
    }
    cmd.stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap()
}

async fn wait_bin_leader(resp: &[SocketAddr], exclude: Option<usize>) -> usize {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        for (i, &addr) in resp.iter().enumerate() {
            if exclude != Some(i)
                && let Ok(mut c) = RespClient::connect(addr).await
                && let Ok(Reply::Bulk(Some(info))) = c.cmd(&[b"INFO"]).await
                && String::from_utf8_lossy(&info).contains("role:Leader")
            {
                return i;
            }
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    panic!("binary cluster timed out waiting for leader");
}

#[tokio::test]
async fn sigkill_leader_failover_and_full_reboot_durability() {
    let tmp = TempDir::new().unwrap();
    let resp = [free_addr(26_500), free_addr(26_500), free_addr(26_500)];
    let raft = [free_addr(26_500), free_addr(26_500), free_addr(26_500)];
    let dirs = [
        tmp.path().join("p1"),
        tmp.path().join("p2"),
        tmp.path().join("p3"),
    ];
    let peers = [(1, raft[0]), (2, raft[1]), (3, raft[2])];

    let mut procs = ChildGuard(vec![
        Some(spawn_bin(1, resp[0], raft[0], &dirs[0], &peers, true)),
        Some(spawn_bin(2, resp[1], raft[1], &dirs[1], &peers, false)),
        Some(spawn_bin(3, resp[2], raft[2], &dirs[2], &peers, false)),
    ]);

    let leader = wait_bin_leader(&resp, None).await;
    let mut c = RespClient::connect(resp[leader]).await.unwrap();
    assert_eq!(
        c.cmd(&[b"SET", b"before", b"yes"]).await.unwrap(),
        Reply::Simple("OK".into())
    );

    // Hard-kill (SIGKILL) leader; survivors elect a new leader and keep committed data.
    let mut killed = procs.0[leader].take().unwrap();
    killed.kill().unwrap();
    let _ = killed.wait();

    let new_leader = wait_bin_leader(&resp, Some(leader)).await;
    let mut c = RespClient::connect(resp[new_leader]).await.unwrap();
    assert_eq!(
        c.cmd(&[b"GET", b"before"]).await.unwrap(),
        Reply::Bulk(Some(b"yes".to_vec()))
    );
    assert_eq!(
        c.cmd(&[b"SET", b"after", b"ok"]).await.unwrap(),
        Reply::Simple("OK".into())
    );

    // Kill all 3 processes and reboot from disk; committed state must survive.
    for slot in &mut procs.0 {
        if let Some(mut ch) = slot.take() {
            let _ = ch.kill();
            let _ = ch.wait();
        }
    }
    for i in 0..3 {
        procs.0[i] = Some(spawn_bin(
            (i + 1) as u64,
            resp[i],
            raft[i],
            &dirs[i],
            &peers,
            false,
        ));
    }

    let rebooted = wait_bin_leader(&resp, None).await;
    let mut c = RespClient::connect(resp[rebooted]).await.unwrap();
    assert_eq!(
        c.cmd(&[b"GET", b"before"]).await.unwrap(),
        Reply::Bulk(Some(b"yes".to_vec()))
    );
    assert_eq!(
        c.cmd(&[b"GET", b"after"]).await.unwrap(),
        Reply::Bulk(Some(b"ok".to_vec()))
    );
}
