# raft-kv

A small, durable, Raft-backed key-value store in Rust that speaks the Redis RESP2 wire protocol on the client port and compact CBOR over HTTP between cluster nodes.

## Quick start

Start a 3-node cluster with persistent volumes:

```sh
docker compose up --build
```

Talk to any node with `redis-cli` (followers transparently forward writes and linearizable reads to the leader):

```sh
redis-cli -p 6379 SET hello world
redis-cli -p 6380 GET hello
redis-cli -p 6381 DEL hello
redis-cli -p 6379 INFO
```

Run directly across 3 machines:

```sh
# Machine 1 (bootstraps initial membership; idempotent on restart)
raft-kv --id 1 --listen-resp 0.0.0.0:6379 --listen-raft 0.0.0.0:7400 \
  --advertise-raft 10.0.0.1:7400 --data-dir /var/lib/raft-kv \
  --bootstrap --peer 1=10.0.0.1:7400 --peer 2=10.0.0.2:7400 --peer 3=10.0.0.3:7400

# Machine 2
raft-kv --id 2 --listen-resp 0.0.0.0:6379 --listen-raft 0.0.0.0:7400 \
  --advertise-raft 10.0.0.2:7400 --data-dir /var/lib/raft-kv

# Machine 3
raft-kv --id 3 --listen-resp 0.0.0.0:6379 --listen-raft 0.0.0.0:7400 \
  --advertise-raft 10.0.0.3:7400 --data-dir /va-r/lib/raft-kv
```

Supported RESP2 commands: `GET`, `SET`, `DEL` (multi-key), `PING`, `INFO`, `QUIT`.

## Verification

Run formatting, strict Clippy lints, and all tests:

```sh
make verify
```

| Guarantee | Mechanism | Proved by |
|---|---|---|
| Binary-safe framing & DoS cap | Incremental `BytesMut` parser + bounded headers + 4 MiB cap | `tests/resp_fuzz.rs` (3,000 fuzz cases, chunk-invariance, boundary gauntlet, CBOR check) |
| Raft log & state-machine storage contract | `fjall` `SyncAll` batches + MVCC snapshots + format-version check | `tests/storage_conformance.rs` (OpenRaft `Suite::test_all`, `proptest` oracle, golden `tests/golden/v1` fixture) |
| No split-brain or stale reads on partition | `ReadIndex` quorum check + single-hop forward guard | `partitioned_leader_rejects_reads_and_writes`, `follower_forwarding_key_limits_and_large_binary_values` |
| Linearizability under concurrent faults | Raft quorum + `ReadIndex` + graceful connection draining | `tests/chaos.rs` (concurrent clients + random partitions/restarts + exact linearizability checker) |
| Log compaction & snapshot integrity | MVCC snapshot + SHA-256 check before atomic install | `snapshot_corrupt_rejection_and_rebuild_after_restart` |
| Crash durability & key-size safety | `SyncAll` before `IOFlushed` + key-bounds validation | `sigkill_leader_failover_and_full_reboot_durability`, `follower_forwarding_key_limits_and_large_binary_values` |