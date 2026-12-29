# AGENTS.md

Instructions for coding agents working on this repository.

The architectural source of truth is [summary.md](summary.md) (condensed SRS and SDD). This file states what is already in the tree, which invariants must not be broken, and how to change the vendored Raft library. When `summary.md` and this file disagree on requirements, follow `summary.md` and update this file.

## What this project is

A fault-tolerant, strongly consistent, sharded key-value database. Each shard is an independent consensus group running **ALO-Consensus** (Asymmetric Log-Oriented Consensus): a Raft-compatible protocol that separates log durability from state-machine execution.

Two replica roles:

| Role                              | Consensus and WAL                                      | RocksDB state machine                     | Ordinary reads                                                       | Write-serving leader                                                                                   |
| --------------------------------- | ------------------------------------------------------ | ----------------------------------------- | -------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| **SER** (State-Executing Replica) | Yes                                                    | Applies committed entries                 | Yes, when leadership or a valid read lease says the state is current | Yes. The normal operational leader must be a SER                                                       |
| **LOR** (Log-Oriented Replica)    | Yes. Votes, persists log entries, counts toward quorum | No. Does not apply ordinary committed ops | No                                                                   | No. If an LOR wins an election, do not serve client writes until leadership moves to an up-to-date SER |

Client operations: `PUT`, `GET`, `DELETE`. Clients must not need to know which machine holds a key. Routing uses a versioned Shard Map.

Central goal: cut redundant storage-engine I/O and state-machine work versus symmetric Raft, without weakening Raft safety, linearizable reads, or the supported failure model.

## Repository layout

Module: `github.com/1337kid/MajorProject` (Go 1.26).

| Path                                                 | Role                                                                                                                                                    |
| ---------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `go.mod`                                             | `replace go.etcd.io/raft/v3 => ./raft`. Application code imports `go.etcd.io/raft/v3`; edits belong in `./raft`.                                        |
| `raft/`                                              | Vendored **etcd raft v3** (`go.etcd.io/raft/v3` v3.7.0). Core algorithm only: no network transport and no disk I/O. Callers implement both.             |
| `internal/node/`                                     | Single-node Ready/Advance driver, file-backed Raft WAL/storage, and in-memory consensus-log test support. Transport and RocksDB are supplied through interfaces. |
| `internal/protocol/`                                 | Shared JSON Raft command format (`NORMAL_OP`, `SPLIT_OP`, `CONFIG_CHANGE`, `NOOP`) and HTTP/JSON client API types/routes.                              |
| `internal/storage/`                                  | RocksDB storage abstraction for SERs: CRUD, atomic `WriteBatch`, `applied_index`, `client_session` dedup, snapshot metadata, and checkpoints.            |
| `internal/transport/`                                | Framed TCP transport for Raft messages: CRC32C-checked protobuf wire codec, inbound listener, and per-peer reconnecting outbound senders.               |
| `internal/cluster_demo/`                             | Five-node localhost TCP ALO lifecycle example (three SERs and two LORs), using temporary file-backed WALs and an in-memory demo applier.                |
| `internal/server/`                                   | Single-shard HTTP/JSON server wiring Raft, TCP transport, WAL, SER RocksDB application, and ReadIndex-backed reads.                                    |
| `cmd/server`, `cmd/client`                           | Runnable server and HTTP/JSON CLI; server membership is provided through startup flags.                                                                 |
| `Dockerfile`, `Dockerfile.dev`, `docker-compose.yml` | Run Go commands via `docker compose exec dev`. Images use Debian `librocksdb` 9.10 with grocksdb v1.9.8.                                                |
| `summary.md`                                         | SRS/SDD summary. Read the relevant section before implementing a component.                                                                             |

Storage engine: [grocksdb](https://github.com/linxGnu/grocksdb) (`github.com/linxGnu/grocksdb`). Do not implement an LSM, SSTables, or compaction. RocksDB runs on SERs only.

`CGO_ENABLED=1` is required wherever grocksdb is linked.

Run all Go tooling inside the development container with `docker compose exec dev`; do not run `go` or `gofmt` directly on the host. For example:

```bash
docker compose exec dev go test ./...
docker compose exec dev gofmt -w internal/node/driver.go
```

## ALO-Consensus implementation status

The library in `raft/` is upstream etcd Raft. Preserve its safety properties and its deterministic state-machine style (same state and input produce the same messages and state). Network and disk stay outside the library, as today.

**Do not model an LOR as an etcd learner.** Learners (`ConfState.Learners`, `Progress.IsLearner`) do not vote and do not count toward quorum. An LOR must vote, persist the replicated log, and count toward `floor(N/2)+1`. Mapping LOR onto learner breaks the design.

The current fork has the following local implementation:

- `raft.Config.ReplicaRole` identifies the process as `ReplicaRoleSER` or `ReplicaRoleLOR`. The zero value is SER.
- The role is local configuration, not learner membership or quorum configuration. LORs remain normal voters.
- A LOR leader rejects normal `MsgProp` entries with `ErrLORCannotPropose`. Configuration-change proposals remain allowed.
- `internal/node.Driver` rejects normal writes locally for a LOR with `ErrLORCannotAcceptWrites`, so no write is proposed to Raft.
- The Ready/Advance driver persists HardState and log entries, calls `Sync` only when `Ready.MustSync` is true, sends persisted messages, applies committed normal entries on SERs only, and calls `Advance` only after the current Ready succeeds.
- The driver tracks `RaftProcessedIndex` separately from `StateAppliedIndex`. A LOR advances the former for committed entries it skipped and does not advance the latter.
- On restart, Raft replays committed entries from the persisted snapshot boundary to reconstruct membership. SERs use RocksDB's persisted applied index to skip state-machine entries already applied; committed configuration changes are still replayed into Raft.
- Snapshot handling is lifecycle-integrated through optional `SnapshotStorage` and `SnapshotInstaller` implementations. A non-empty `Ready.Snapshot` is persisted through `SnapshotStorage` and installed through `SnapshotInstaller` before `Advance`; without an installer, `ErrSnapshotUnsupported` leaves the Ready unadvanced.
- ReadIndex confirmations are delivered from `Ready.ReadStates` through `ReadStateHandler`; volatile soft-state and status updates are available through `LifecycleObserver`.
- The driver exposes leadership transfer, forget-leader, ReadIndex, peer unreachable, and snapshot-report operations through its public lifecycle methods.
- AsyncStorageWrites must remain disabled: the driver does not read or advance past a Ready until persistence and required state-machine work for that Ready complete.
- `internal/node.memLog` is test support only. It replaces conflicting uncommitted suffixes, but it is not a durable consensus WAL.
- `internal/node.WAL` implements `DurableLog`, `SnapshotStorage`, and the vendored `raft.Storage`. It uses CRC32C-framed protobuf records, truncates incomplete trailing frames during recovery, and fails on complete-record corruption.
- `internal/node.RoleMap` tracks member replica roles (`SER`/`LOR`) via JSON `ConfChangeRoleContext` in `pb.ConfChange.Context` / `ConfChangeV2.Context`, keeping LORs as normal voters (`ConfChangeAddNode`) and ignoring learners. `Driver.walk` updates `Options.Roles` automatically when config changes apply.
- `internal/node.LORHandoff` monitors a local LOR replica and calls `Driver.TransferLeadership` to move leadership to the highest-`Match` SER voter (tie-break lowest node ID), retrying until leadership leaves the LOR.
- `internal/transport.TCPTransport` implements `node.Transport` over TCP using length-prefixed, CRC32C-checked protobuf frames, bounded per-peer outbound queues with exponential reconnect backoff, and `PeerReporter` notifications (`ReportUnreachable` / `ReportSnapshot`) so transient peer failures do not stop the Ready loop.
- `internal/server.Run` wires one single-shard Raft replica to the durable WAL and TCP transport. SERs use RocksDB and serve writes only as leader, deduplicating `(client_id, sequence_num)` atomically via `RocksDBStorage.ApplyBatchWithSession` (idempotent `200 OK` on retry, `409` on stale/in-flight); GET uses `ReadIndex`, waits for `StateAppliedIndex >= ReadIndex`, re-verifies SER leadership before reading RocksDB, and fails fast on leadership loss. LORs persist consensus state, reject reads and writes, and transfer leadership to an up-to-date SER.
- `cmd/server` accepts `--id`, `--role`, `--raft-addr`, `--http-addr`, `--data-dir`, `--peers`, and optional `--peer-roles`. `cmd/client` supports HTTP/JSON PUT, GET, DELETE, and status requests.

The remaining library and integration gaps include:

- Production server lifecycle and operational hardening, including supervision and graceful recovery tests across process crashes.
- Snapshot creation, transfer, and installation are not yet wired into the production server.
- Client routing is direct-to-node only; there is no shard router or replicated Shard Map.
- Membership changes and shard split/rebalancing are not wired into the running server.

Keep upstream tests passing unless a change intentionally alters protocol behavior. Add tests for the new role, quorum membership, and the SER leadership constraint. Upstream datadriven tests under `raft/testdata/` and `raft/rafttest/` are part of the safety net; update them when outputs change for a real reason, and say why in the commit or PR.

Protobuf changes under `raft/raftpb/` must stay generated-code consistent (`raft/scripts/genproto.sh`). Do not hand-edit `raft.pb.go` as the long-term source.

## Hard invariants

1. Consensus participation and state-machine execution stay separate.
2. Every SER and every LOR persists a consensus WAL and acknowledges an entry only after that persistence succeeds.
3. Only durable acknowledgments count toward commit quorum.
4. Only SERs apply committed `NORMAL_OP` entries to RocksDB, in log order. `last_applied <= commit_index`. An entry is applied at most once across restarts.
5. LORs do not serve ordinary reads from local materialized state.
6. The operational write-serving leader is a SER.
7. A minority partition must not commit writes.
8. Committed entries are not lost within the supported failure model. Only a sufficiently up-to-date log may win an election.
9. Each shard is its own consensus group. Do not broadcast a key request to unrelated shards.
10. Linearizable point reads: a leader confirms leadership (heartbeat quorum or a valid lease), obtains a ReadIndex, and waits until `last_applied >= ReadIndex` before `Get`. Follower SER reads are optional and only when the leader has established that the follower is current enough. Never weaken reads for throughput.
11. The consensus WAL and RocksDB’s internal WAL are different logs. `WriteOptions.disableWAL = true` is a proposed optimization for bulk apply batches, not a default. Crash recovery must still rebuild SER state from a snapshot plus the consensus log.
12. Do not replace RocksDB, and do not bypass quorum.

Correctness outranks throughput. In particular: log durability and ordering, term and index checks, quorum, commit index, applied index, duplicate client requests (`client_id`, `sequence_num`), crash recovery, leader change, snapshot boundaries, and linearizable reads.

## Logical model

Implement these fields even if Go structs gain persistence, network, or concurrency fields.

**Log entry.** `term`, `index`, `type` (`NORMAL_OP`, `SPLIT_OP`, `CONFIG_CHANGE`, `NOOP`), `key`, `value`, `client_id`, `sequence_num`. Client ops are PUT and DELETE inside `NORMAL_OP`.

**Node.** `node_id`, replica role (SER or LOR), consensus role (follower, candidate, leader), `current_term`, `voted_for`, `commit_index`, `last_applied`, log.

**Shard descriptor.** `shard_id`, key range (`start_key`, `end_key`), `config_version`, SER endpoints, LOR endpoints, current leader.

**Write path.** Router picks the shard, request goes to the SER leader, leader appends the consensus WAL, AppendEntries go to every peer, followers check previous index and term, truncate conflicting uncommitted suffixes, persist, and ack. Commit after a majority and Raft’s commit rules. SERs apply with `rocksdb::WriteBatch` (PUT → Put, DELETE → Delete). LORs skip apply. Then the leader responds. Order of committed operations is preserved.

**Read path.** Router, then leader (or a leased follower SER). Never an LOR.

**Recovery.** Leader loss: election, then a SER resumes writes; committed data remains. Follower catch-up: replicate the missing suffix. If the log was compacted, install a SER snapshot and resume from the snapshot boundary. RocksDB `IngestExternalFile` is an allowed fast path for data movement, not a requirement to skip consistency checks.

**Sharding.** Background split when a shard crosses configured thresholds (key count, bytes, QPS, skew): choose a boundary, commit `SPLIT_OP` on the parent group, create two child ranges, update the Shard Map. Rebalancing should move as little data as practical. Ownership transfer must not serve the same key from two shards or from none.

## Decisions the SRS/SDD do not make

Do not fill these in by coding as if they were specified. Name the gap, list alternatives and their effect on safety, recommend one approach that preserves the architecture, and mark the recommendation as a recommendation.

- Production WAL lifecycle: segmentation, physical compaction, and multi-process ownership. The current record framing, checksum, sync, and tail-recovery behavior is documented in `summary.md`.
- Exact AppendEntries and RequestVote payloads beyond what etcd raft already defines, and how SER/LOR membership is stored in conf change.
- SER promotion and leadership transfer after an LOR wins an election, including how that SER reconstructs RocksDB state. **Team decision:** while an LOR is leader it continues rejecting normal writes; select the SER voter with the highest matched log index (tie-break by lowest node ID) and call `Driver.TransferLeadership`, retrying until leadership moves to a SER.
- Full crash protocol tying consensus WAL, `last_applied`, snapshots, and RocksDB files.
- Snapshot metadata, boundary term and index, atomic install, WAL truncation, and interrupted install.
- How the Shard Map is replicated and how split ownership becomes atomic.

## Team-decided conventions

- **Log entry format:** JSON payload defined in `internal/protocol` (`entry_type`, `op_type`, `key`, `value`, `client_id`, `sequence_num`, `split_key`; `[]byte` fields base64-encoded for binary safety).
- **Client API:** HTTP/JSON (`PUT /kv/{key}`, `GET /kv/{key}`, `DELETE /kv/{key}`, `GET /status`) using Go stdlib `net/http` and the shared types in `internal/protocol`.
- **Node startup flags:** `--id`, `--role` (`ser`|`lor`), `--raft-addr`, `--http-addr`, `--data-dir`, `--peers` (`id=addr,...`), and optional `--peer-roles` (`id=ser|lor,...`).
- **LOR→SER handoff:** immediate leadership transfer via `Driver.TransferLeadership` to the SER voter with the highest matched log index (tie-break lowest node ID).

Inspect the code before proposing a new module. Do not duplicate etcd raft’s log, quorum, or conf-change machinery in the application if the library already provides it. Extend `raft/` when the behavior is consensus safety; keep WAL files, networking, routing, and RocksDB in the database.

## How to implement

For each substantial component, before writing a large change:

1. State its responsibility, inputs, outputs, and which layer it sits in (client API, shard router, consensus, WAL, state machine).
2. State persistence and concurrency requirements.
3. Implement in small steps with unit tests.
4. Where the component can crash or lose a peer, test recovery.

Suggested build order, unless the user directs otherwise:

1. Production WAL lifecycle decisions such as segmentation and physical compaction, plus durable integration in a running server (both roles).
2. SER/LOR role in the raft fork, with tests that LORs vote and that an LOR is not the write-serving leader. The local role is implemented and tested; membership replication and transfer remain.
3. Single-shard node: propose, replicate, commit; SER applies to RocksDB; LOR does not. The Ready/Advance driver, file-backed Raft storage, RocksDB storage abstraction, TCP transport, and initial server wiring are implemented.
4. Production-grade restart, crash recovery, and snapshot lifecycle.
5. Multi-shard routing and Shard Map.
6. Membership change, split, rebalancing.
7. Benchmarks versus a symmetric all-SER configuration.

The client interface is HTTP/JSON, with a CLI in `cmd/client`. The current client does not perform routing or automatic leader retries.

Linux is the primary environment. The Docker image is the reliable way to build with RocksDB. Windows and macOS are in scope only as far as the existing toolchain allows; do not block core work on them.

## Testing

- Unit: WAL append and recovery, truncation, term and index checks, quorum math, RocksDB wrapper, apply-once, role handling.
- Consistency: crashes, partitions, leader changes, and concurrent requests. Jepsen-style or equivalent linearizability checks are a project requirement, not an optional extra.
- Chaos: `SIGKILL` and partitions; committed keys must remain.
- Performance, when asked to evaluate: throughput, average / P95 / P99 latency, failover time, recovery time, disk write amplification, storage footprint, rebalancing bytes. Compare symmetric Raft (all SER) with ALO configurations. YCSB A–F is the named workload set.

Run the raft package tests after any change under `raft/`:

```bash
docker compose exec dev sh -c 'cd raft && go test ./...'
```

Run application tests from the module root:

```bash
docker compose exec dev go test ./...
```

CGO and RocksDB headers must be present for packages that import grocksdb.

The latest role and node-driver coverage includes:

- `raft/replica_role_test.go`: LOR voters, LOR and SER leader proposal behavior, and configuration-change proposals.
- `internal/node/driver_test.go`: local LOR write rejection, persist-before-send ordering, conflicting suffix replacement, Ready serialization, SER-only application, snapshot rejection, and a live single-node proposal.
- `internal/node/roles_handoff_test.go`: `RoleMap` and `ConfChange`/`ConfChangeV2` role encoding, learner exclusion, SER candidate selection/tie-breaking, and a live 3-node (`1 LOR + 2 SER`) LOR→SER leadership transfer test.
- `internal/storage/rocksdb_test.go`: RocksDB initialization, CRUD, atomic `WriteBatch`, reopen persistence, `ApplyBatch`/`AppliedIndex` crash-recovery idempotency, `ClientSession` dedup persistence, checkpoint creation/restoration, and resource cleanup.
- `internal/transport/codec_test.go` and `internal/transport/tcp_test.go`: Raft frame serialization/deserialization, size/corruption checks, unreachable-peer isolation, peer restart reconnection, and a live 3-node (`2 SER + 1 LOR`) `Driver` + `WAL` + `TCPTransport` cluster with follower crash/restart catch-up.
- `internal/server/server_test.go`: multi-node (`2 SER + 1 LOR`) HTTP `PUT`/`GET`/`DELETE` with `(client_id, sequence_num)` retry idempotency, stale write rejection, leader-failover dedup persistence, LOR/follower read-write rejection (with no RocksDB on LORs), concurrent duplicate Raft entry dedup, leadership-loss fail-fast on `GET`, and `waitApplied` wakeup behavior.

## Working style

- Read the surrounding code and `summary.md` before editing. Match existing etcd raft style inside `raft/` (Apache-licensed upstream). New application code should stay idiomatic Go.
- Do not revert or reformat unrelated raft files.
- Do not commit unless the user asks.
- Do not weaken a test to go green.
- Comments only where the safety argument is not obvious from the code.
- Protobuf and conf-change changes need tests at the raft layer and at the node that consumes them.

If a change would let an LOR apply ordinary writes, serve stale reads, commit without a durable majority, or elect a write leader that is not a SER, stop and redesign.
