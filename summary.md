# Distributed Key-Value Database with Asymmetric Raft-Based Replication

## 1. Project Overview

We are developing a **fault-tolerant, strongly consistent, distributed key-value database using an asymmetric Raft-based replication architecture called ALO-Consensus (Asymmetric Log-Oriented Consensus).**

The project aims to combine the consistency and fault-tolerance guarantees of Raft with reduced storage and computational overhead through asymmetric replication.

The database distributes its keyspace across multiple shards. Each shard operates as an independent consensus group, with its own leader, followers, replicated write-ahead log (WAL), and state-executing replicas.

The key architectural idea is to separate two responsibilities that conventional Raft replicas normally perform together:

1. **Log durability and consensus:** Ensuring that operations are replicated and committed safely across a majority of replicas.
2. **State-machine execution:** Applying committed operations to the actual key-value database.

This separation is achieved through two types of replicas:

- **SER (State-Executing Replica):** Participates in consensus, persists replicated log entries, and executes committed operations against RocksDB.
- **LOR (Log-Oriented Replica):** Participates in consensus and persists replicated log entries but does not execute operations against RocksDB.

Consequently, not every replica needs to perform the expensive storage-engine operations associated with every committed write.

RocksDB is the persistent storage engine used to maintain the materialized key-value state on SER nodes.

The project is intended to demonstrate that asymmetric replication can reduce redundant disk I/O, CPU utilization, storage-engine write amplification, and unnecessary state-machine execution while preserving the safety and consistency properties required by the underlying Raft-compatible protocol.

---

## 2. Problem Being Addressed

In conventional Raft-based distributed databases, every replica typically performs the following operations:

1. Receives a client write.
2. Receives the corresponding replicated log entry.
3. Persists the entry.
4. Participates in consensus and commitment.
5. Applies the committed entry to its local state machine.
6. Writes the resulting state to its storage engine.

This means that all replicas maintain a materialized copy of the database state.

Although this provides straightforward replication, it introduces considerable overhead:

- Redundant storage-engine writes across replicas.
- Repeated execution of the same operation.
- Increased disk I/O.
- Increased CPU consumption.
- Write amplification across multiple storage engines.
- Additional memory and storage requirements.
- Potential contention during write-intensive workloads.

Our project attempts to reduce these costs.

Instead of requiring every replica to maintain a fully materialized database state, we distinguish between replicas responsible for executing operations and replicas responsible primarily for maintaining the replicated log.

**The important distinction is that consensus participation and state-machine execution are separate responsibilities.**

A LOR still participates in consensus and provides durable log acknowledgments. It is not simply an inactive backup or a node that receives occasional replication.

It maintains the replicated log but skips RocksDB state-machine execution.

---

## 3. Overall System Architecture

The system consists of four major architectural layers.

### 3.1 Client and Request Interface

Users interact with the database through a command-line client or an
application using the HTTP/JSON API. HTTP/JSON is the client protocol; protobuf
is used only for internal Raft message transport.

The supported fundamental operations are:

- `PUT(key, value)`
- `GET(key)`
- `DELETE(key)`

Clients should not need to know which physical machine contains a particular key.

They can connect to an available database node or proxy, and the system determines the appropriate shard and leader.

### 3.2 Sharding and Routing Layer

The global keyspace is divided into multiple independent shards.

Each shard has its own consensus group.

A shard router uses a globally synchronized Shard Map to determine:

- Which shard owns a given key.
- Which nodes belong to that shard.
- Which nodes are SERs.
- Which nodes are LORs.
- Which node is currently the leader.
- Which configuration version is valid.

The database should support either consistent-hashing-based partitioning or range-based partitioning, as described in the design documents.

Requests should be routed only to relevant shards rather than unnecessarily broadcast throughout the cluster.

### 3.3 Consensus and Replication Layer

Each shard operates an independent ALO-Consensus group.

This layer is responsible for:

- Leader election.
- Heartbeat communication.
- Log replication.
- Log consistency checks.
- Majority quorum calculation.
- Commit-index advancement.
- Leader failover.
- Replica synchronization.
- Recovery of lagging replicas.

Both SERs and LORs participate in these consensus responsibilities.

### 3.4 Storage and State-Machine Layer

The storage layer is responsible for maintaining the actual key-value state.

RocksDB is used as the embedded persistent storage engine.

Only SERs continuously apply committed log entries to RocksDB.

LORs retain the replicated WAL without applying ordinary operations to the state machine.

The distributed database must communicate with RocksDB through an abstraction layer rather than implementing its own LSM-tree, SSTable management, or compaction engine.

---

## 4. ALO-Consensus: Core Architectural Concept

ALO-Consensus is the central innovation of this project.

It is an asymmetric adaptation of Raft in which log replication and state-machine execution are decoupled.

### 4.1 Replica Types

**State-Executing Replica (SER)**

A SER:

- Maintains a local persistent WAL.
- Participates in leader elections.
- Votes in consensus.
- Receives AppendEntries RPCs.
- Validates incoming log entries.
- Persists replicated entries.
- Acknowledges successfully persisted entries.
- Tracks the commit index.
- Applies committed entries sequentially to RocksDB.
- Maintains the materialized key-value state.

A SER can be a leader or follower.

The SDD specifies that the normal write-serving leader must be a SER.

**Log-Oriented Replica (LOR)**

A LOR:

- Maintains a local persistent WAL.
- Participates in leader elections and consensus.
- Receives AppendEntries RPCs.
- Validates incoming log entries.
- Persists replicated entries.
- Acknowledges successfully persisted entries.
- Contributes to quorum formation.
- Tracks commitment logically.
- Does not execute normal committed operations against RocksDB.

A LOR therefore acts as a lightweight durability guarantor.

It does not maintain the continuously updated materialized key-value state required for ordinary database reads.

### 4.2 Why LORs Matter

Suppose a consensus group contains five replicas:

- SER 1
- SER 2
- LOR 1
- LOR 2
- LOR 3

The majority quorum is:

`floor(5 / 2) + 1 = 3`

If the leader replicates a write and obtains durable acknowledgments from three replicas, the entry can be committed, subject to Raft's term and commitment rules.

The replicas do not all need to execute that write against RocksDB.

SERs apply the committed operation, while LORs retain the log.

This reduces the amount of redundant state-machine work performed throughout the cluster.

Note: The example illustrates the intended architecture, not a mandated replica configuration.

### 4.3 Consensus State

The SDD defines the following important node parameters:

- `current_term`: Current Raft term.
- `replica_role`: SER or LOR.
- `consensus_role`: Follower, Candidate, or Leader.
- `log[]`: Replicated log.
- `commit_index`: Highest known committed log index.
- `last_applied`: Highest state-machine index applied locally.

These parameters must be maintained consistently throughout elections, replication, commitment, and recovery.

---

## 5. Write-Ahead Log (WAL)

The WAL is a fundamental component of the project.

It is the authoritative replicated record of operations used by ALO-Consensus.

Every replica, whether SER or LOR, must maintain a persistent log.

The WAL serves multiple purposes:

1. Durable recording of operations.
2. Replication between consensus-group members.
3. Consensus and commitment tracking.
4. Recovery after process or machine failures.
5. Synchronization of lagging replicas.
6. Log compaction and snapshot-based recovery.

### 5.1 WAL Responsibilities

The consensus layer must ensure that a log entry is persisted before the replica acknowledges successful replication.

Both SERs and LORs must support this behavior.

The WAL must support the operations needed by Raft-compatible replication, including:

- Appending entries.
- Reading entries by index.
- Tracking log indices and terms.
- Checking previous-log index and term.
- Detecting log inconsistencies.
- Truncating conflicting uncommitted suffixes.
- Synchronizing missing entries.
- Recovering persisted entries after restart.
- Supporting log compaction when snapshots are available.

### 5.2 Log Entry Structure

The SDD defines the following logical structure:

```cpp
enum EntryType {
    NORMAL_OP,
    SPLIT_OP,
    CONFIG_CHANGE,
    NOOP
};

struct LogEntry {
    uint64_t term;
    uint64_t index;
    EntryType type;
    std::string key;
    std::string value;
    uint64_t client_id;
    uint64_t sequence_num;
};
```

The implementation should preserve these logical fields.

The entry types serve different purposes:

- `NORMAL_OP`: Ordinary key-value operations.
- `SPLIT_OP`: Shard-splitting metadata operations.
- `CONFIG_CHANGE`: Cluster or replica configuration changes.
- `NOOP`: No-operation entries used by the consensus protocol.

The SDD also describes client operations using:

`Op = <Type, Key, Value, ClientID, SeqNo>`

where Type includes PUT and DELETE.

The client ID and sequence number can be used to identify client requests and support duplicate-request handling.

### 5.3 WAL and RocksDB Are Different

A particularly important implementation distinction:

**The consensus WAL is not the same thing as RocksDB's internal WAL.**

There are two separate logging mechanisms in the proposed design.

**Consensus WAL:**

- Maintained by the distributed database.
- Exists on both SER and LOR nodes.
- Stores replicated Raft log entries.
- Used for consensus, commitment, and recovery.
- Represents the authoritative operation history.

**RocksDB internal WAL:**

- Maintained internally by RocksDB.
- Associated with the storage engine's own persistence mechanism.
- Relevant to SER state-machine execution.
- The SDD proposes configuring RocksDB's WAL behavior to avoid redundant logging when the consensus WAL already provides the required durability.

The SDD specifically mentions:

`WriteOptions::disableWAL = true`

for bulk batch applications.

This is a proposed optimization, not a blanket instruction to disable RocksDB's WAL without evaluating crash consistency and recovery requirements.

The implementation must ensure that the materialized RocksDB state can be reconstructed safely from snapshots and the consensus log when necessary.

### 5.4 Important WAL Implementation Considerations

When implementing the WAL, investigate and establish:

- Persistent record format.
- Serialization and deserialization.
- Entry framing and record boundaries.
- Disk append behavior.
- Durability and fsync requirements.
- Recovery after incomplete or partially written records.
- Index and term validation.
- Log truncation.
- Log synchronization between leader and followers.
- Crash recovery.
- Log compaction.
- Snapshot integration.
- Concurrent access and synchronization.

These are implementation decisions that must be made carefully.

The SRS and SDD specify the logical WAL responsibilities but do not fully define its physical file format, segmentation strategy, checksumming, fsync policy, or exact on-disk recovery procedure.

Do not assume these details have already been decided.

### Current repository implementation

`internal/node.WAL` is the current disk-backed implementation of `DurableLog`,
`SnapshotStorage`, and the vendored `raft.Storage` interface. It stores protobuf
HardState, entry batches, and snapshots in one append-only file. Each record is
framed as a big-endian 32-bit payload length, its bitwise complement, a
record-type byte plus payload, and a CRC32C checksum over the header, type, and
payload. `Sync` synchronizes preceding records; closing also synchronizes
pending writes.

Recovery replays complete records in order, truncates an incomplete final
frame, and fails on complete records with invalid checksums or payloads. A
HardState commit index remains separate from the last log index; recovery
rejects a HardState that commits beyond the recovered log. Applying a snapshot
persists it and compacts the in-memory prefix, retaining a suffix only when its
boundary term matches. Old WAL records are not physically reclaimed, so
segmentation and crash-safe file compaction remain future production decisions.

---

## 6. Write Operation Lifecycle

The SDD describes the following write execution workflow.

Consider:

`PUT("name", "Alice")`

### Step 1: Client Request

The client sends a PUT request.

The request reaches the shard router, which determines the responsible shard.

### Step 2: Leader Identification

The request is routed to the current leader of that shard.

The normal write-serving leader must be a SER.

### Step 3: Local WAL Append

The leader creates a log entry:

`E = <term, index, operation>`

The entry is appended to the leader's local persistent WAL.

### Step 4: Parallel Replication

The leader sends AppendEntries RPCs to all peers in the consensus group.

Both SERs and LORs receive these RPCs.

Each follower:

1. Checks the previous log index.
2. Checks the previous log term.
3. Validates the incoming entry.
4. Resolves conflicting uncommitted log entries when necessary.
5. Appends the new entry to its persistent WAL.
6. Returns an acknowledgment containing its matched index.

### Step 5: Quorum Determination

The leader waits for acknowledgments from a majority:

`M = floor(N / 2) + 1`

Only successfully persisted log entries should count toward durable replication acknowledgments.

Once the required quorum is reached and Raft's commitment conditions are satisfied, the leader advances its commit index.

### Step 6: Selective State-Machine Execution

The leader and follower SERs apply committed entries sequentially.

They use RocksDB's atomic WriteBatch functionality.

LORs skip state-machine execution.

They retain their replicated logs.

### Step 7: Client Response

After commitment and the required state-machine execution, the leader returns the operation result to the client.

The write path should preserve the ordering of committed operations.

---

## 7. RocksDB Integration

RocksDB is the embedded storage engine for SERs.

The project should not implement a separate storage engine.

### 7.1 Storage Responsibilities

RocksDB handles:

- Persistent key-value storage.
- Key lookup.
- Key insertion and updates.
- Key deletion.
- MemTable management.
- SSTable creation.
- Compaction.
- Block caching.
- Bloom filters.

### 7.2 Applying Committed Operations

The SDD specifies using:

`rocksdb::WriteBatch`

for applying committed operations atomically.

For example:

- PUT becomes a RocksDB Put operation.
- DELETE becomes a RocksDB Delete operation.

Committed entries must be applied sequentially.

### 7.3 Applied Index

Every SER maintains a `last_applied` index.

The relationship is:

`last_applied <= commit_index`

The state machine should apply entries from:

`last_applied + 1` through `commit_index`

After successful application, the applied index advances.

The implementation must ensure that an entry is not applied more than once after recovery.

### 7.4 Storage Optimization

The SDD proposes:

- MemTable tuning.
- Bloom filters.
- Block cache.
- Atomic WriteBatch transactions.
- Avoiding redundant RocksDB WAL writes where safe.

The objective is to minimize unnecessary I/O while maintaining recoverable and consistent state.

---

## 8. Read Operation Lifecycle

The database must provide strongly consistent, linearizable point reads.

The proposed GET execution path is:

1. Client sends `GET(key)`.
2. Shard router identifies the appropriate shard.
3. Request is sent to the current shard leader.
4. Leader confirms its leadership using a heartbeat round or valid leader lease.
5. Leader obtains the appropriate ReadIndex.
6. Leader waits until `last_applied >= ReadIndex`.
7. Leader queries RocksDB using `rocksdb::DB::Get()`.
8. Result is returned to the client.

The SDD also mentions optional read delegation to follower SERs.

A follower SER may serve reads when the leader has established a valid lease or otherwise verified that the follower can serve a sufficiently up-to-date state.

LORs must not serve ordinary reads from their local state because they do not continuously execute committed operations against RocksDB.

Read consistency must never be compromised merely to increase throughput.

---

## 9. Leader Election and Failover

The database uses Raft-compatible leader election.

Each node maintains:

- Current term.
- Voted-for node.
- Consensus role.
- Heartbeat timeout.
- Log state.

### Election Process

1. Followers monitor leader heartbeats.
2. If a heartbeat timeout occurs, a follower becomes a candidate.
3. The candidate increments its term.
4. It requests votes from peers.
5. Nodes evaluate the candidate's log freshness.
6. A candidate receiving the required quorum becomes leader.

The election mechanism must preserve Raft's safety requirements.

Only nodes with sufficiently up-to-date logs should be eligible to win elections.

### SER/LOR Leadership Constraint

The SDD specifies that the normal operational leader must be a SER.

If an LOR wins an election, it must not directly begin serving normal client writes.

Instead, the system must promote an appropriate SER or transfer leadership to an up-to-date SER before resuming normal write service.

The exact mechanics of SER promotion, state reconstruction, and leadership transfer need to be established during implementation.

---

## 10. Failure Handling and Recovery

### 10.1 Leader Failure

When the current leader crashes:

- Followers detect missing heartbeats.
- An election begins.
- A sufficiently up-to-date candidate obtains a majority.
- Leadership stabilizes.
- A SER becomes the operational write-serving leader.
- Client writes resume.

Committed data must not be lost.

### 10.2 Follower Failure

When a follower crashes and reconnects:

- The leader identifies the follower's log position.
- Missing entries are replicated from the leader.
- The follower validates and persists incoming entries.
- Its log becomes synchronized.

### 10.3 Snapshot Recovery

If the follower is too far behind and the required log entries have already been compacted, the leader must use snapshot-based recovery.

The SDD describes:

1. Generating a point-in-time snapshot on a SER.
2. Streaming the snapshot to a lagging or new SER.
3. Installing the snapshot.
4. Resuming log replication from the snapshot boundary.

RocksDB SSTable ingestion through `IngestExternalFile` is mentioned as a possible efficient mechanism for data movement.

### 10.4 Network Partitions

The system must use majority quorum rules.

A minority partition must not be allowed to commit conflicting writes.

The majority partition should continue operating when the supported failure assumptions are satisfied.

---

## 11. Sharding and Dynamic Partitioning

The global database keyspace is divided into multiple independent shards.

Each shard has:

- A shard ID.
- A key range or partition boundary.
- A consensus group.
- SER membership.
- LOR membership.
- A current leader.
- A configuration version.

The SDD defines the following logical structure:

```cpp
struct ShardDescriptor {
    uint32_t shard_id;
    std::string start_key;
    std::string end_key;
    uint64_t config_version;
    std::vector<NodeEndpoint> ser_replicas;
    std::vector<NodeEndpoint> lor_replicas;
    NodeEndpoint current_leader;
};
```

### Shard Map

The Shard Map is a globally synchronized and versioned routing directory.

It is used by clients, gateways, or database nodes to determine the destination of requests.

### Dynamic Shard Splitting

Background monitoring tracks:

- Key count.
- Stored data volume.
- Request QPS.
- Workload skew.

If a shard exceeds its configured threshold, the system can schedule a split.

The described workflow is:

1. Identify a split boundary key.
2. Commit a `SPLIT_SHARD` metadata entry through the original consensus group.
3. Create two child shards with disjoint key ranges.
4. Update the routing metadata.

### Minimal-Data Rebalancing

When nodes join, leave, or experience data imbalance, the system should minimize transferred data.

The SDD proposes techniques inspired by coded data rebalancing and RocksDB SSTable ingestion.

The goal is to avoid expensive key-by-key deserialization and transfer when efficient SSTable-based movement is possible.

---

## 12. Main Data Structures

The following logical structures are explicitly defined in the SDD.

### Log Entry

```cpp
enum EntryType {
    NORMAL_OP,
    SPLIT_OP,
    CONFIG_CHANGE,
    NOOP
};

struct LogEntry {
    uint64_t term;
    uint64_t index;
    EntryType type;
    std::string key;
    std::string value;
    uint64_t client_id;
    uint64_t sequence_num;
};
```

### Node State

```cpp
enum ReplicaRole {
    ROLE_SER,
    ROLE_LOR
};

enum ConsensusRole {
    FOLLOWER,
    CANDIDATE,
    LEADER
};

struct NodeState {
    uint32_t node_id;
    ReplicaRole replica_role;
    ConsensusRole consensus_role;
    uint64_t current_term;
    int32_t voted_for;
    uint64_t commit_index;
    uint64_t last_applied;
    std::vector<LogEntry> log;
};
```

### Shard Descriptor

See the Shard Map definition in Section 11.

These structures describe the intended logical model. The final implementation may require additional fields for persistence, networking, concurrency, recovery, and configuration management.

---

## 13. Functional Requirements

The database should support:

1. PUT operations.
2. GET operations.
3. DELETE operations.
4. Multiple independent shards.
5. Shard-aware request routing.
6. ALO-Consensus replication.
7. SER and LOR replica roles.
8. Leader election.
9. Log replication.
10. Quorum-based commitment.
11. Persistent WAL storage.
12. RocksDB integration on SERs.
13. Snapshot generation and installation.
14. Node joining and removal.
15. Failure detection and recovery.
16. Adaptive shard splitting.
17. Minimal-data rebalancing.
18. Cluster monitoring and status reporting.
19. Performance benchmarking.

The system should expose a simple interface that hides physical data placement from normal clients.

---

## 14. Technology and Operating Environment

The SRS establishes the following environment:

- Linux is the primary development and testing environment.
- Windows and macOS are intended to be supported.
- RocksDB is the persistent storage engine.
- Networking and serialization libraries will be selected as needed.
- Git will be used for version control.
- Docker and Docker Compose may be used for containerized deployment.

Minimum development hardware:

- 4 GB RAM.
- Dual-core processor.
- Sufficient disk space.
- Network connectivity for multi-node deployment.

The SRS does not mandate a specific implementation programming language or networking framework.

Do not assume that a particular framework or language has been selected unless the existing repository establishes it.

---

## 15. Performance Evaluation

The project must evaluate its efficiency against conventional symmetric Raft replication.

Important metrics include:

### Write Throughput

Operations completed per second.

### Read and Write Latency

Measure:

- Average latency.
- P95 latency.
- P99 latency.

### Leader Failover Time

Time required to elect a new leader and resume write operations.

### Recovery Time

Time required for a failed replica to catch up or recover from a snapshot.

### Storage and I/O Amplification

Measure reductions in:

- Disk write bandwidth.
- Storage-engine operations.
- Storage footprint.
- Redundant state-machine execution.

### Rebalancing Overhead

Measure:

- Network bytes transferred.
- Throughput degradation.
- Data movement overhead.

### Benchmarking

The SDD mentions YCSB workload profiles A through F.

The SRS also expects comparisons against conventional Raft configurations where applicable.

---

## 16. Testing and Validation

Testing must cover correctness, consistency, fault tolerance, and performance.

### Unit and Component Tests

Test:

- WAL append.
- WAL recovery.
- Log truncation.
- Term and index validation.
- Quorum calculations.
- RocksDB wrappers.
- State-machine application.
- Replica role handling.

### Consistency Tests

Use Jepsen-style testing and fault injection to verify linearizability.

Test scenarios involving:

- Network delays.
- Network partitions.
- Process crashes.
- Leader changes.
- Concurrent requests.

### Chaos and Failover Tests

Inject:

- SIGKILL.
- Simulated network partitions.
- Replica failures.

Verify that committed data is preserved and that the system recovers correctly.

### Performance Tests

Use synthetic workloads and YCSB profiles.

Compare:

- Conventional Raft.
- ALO-Consensus.
- Different SER/LOR configurations.

The purpose is to determine whether reduced state-machine execution produces measurable performance benefits.

---

## 17. Architectural Constraints and Important Rules

The following are core requirements and must not be violated.

1. Consensus and state-machine execution must remain separate responsibilities.
2. Both SERs and LORs must participate in log replication and quorum formation.
3. Both SERs and LORs must persist their replicated WAL entries.
4. Only SERs continuously apply committed operations to RocksDB.
5. LORs must not be treated as ordinary database replicas capable of serving current materialized-state reads.
6. The operational write-serving leader must be a SER.
7. Committed operations must be applied in order.
8. The system must preserve Raft-compatible safety guarantees.
9. A minority partition must not commit writes.
10. RocksDB must be used rather than implementing a separate storage engine.
11. Each shard must operate as an independent consensus group.
12. Shard movement must preserve data consistency.
13. Read operations must not return stale results.
14. Committed data must not be lost within the supported failure model.

---

## 18. Important Distinctions and Unspecified Design Decisions

The SRS and SDD establish the high-level architecture and logical execution flows, but they do not completely specify every low-level implementation decision.

When implementing the project, distinguish between documented requirements and decisions that still need to be made.

In particular:

### WAL

The documents do not fully specify:

- Physical WAL file layout.
- Record framing.
- Checksums.
- Segment rotation.
- Exact fsync policy.
- Recovery from partial writes.
- Concurrent append synchronization.
- Exact log-compaction implementation.

### Raft Integration

The documents do not completely specify:

- Whether an existing Raft implementation will be modified or consensus will be implemented directly.
- The precise AppendEntries and RequestVote message formats.
- The full Raft log-repair algorithm.
- The exact SER promotion protocol.
- How membership changes interact with SER/LOR roles.

### RocksDB

The documents propose bypassing redundant RocksDB WAL writes in some circumstances, but do not fully specify the complete crash-recovery protocol linking the consensus WAL, applied index, and RocksDB persistence.

### Snapshots

The documents establish snapshot creation and installation but do not completely define:

- Snapshot metadata format.
- Snapshot boundary terms and indices.
- Atomic installation procedure.
- WAL truncation coordination.
- Recovery behavior if snapshot installation is interrupted.

### Sharding

The documents establish the Shard Map and shard splitting but do not completely define the distributed metadata management protocol or atomic ownership-transfer procedure.

**Do not silently invent these details. Identify the missing decision, examine the existing implementation, and recommend an approach that preserves the documented architecture.**

---

## 19. Overall Project Goal

The final deliverable is a working distributed key-value database that:

- Supports PUT, GET, and DELETE.
- Distributes data across multiple shards.
- Uses independent Raft-compatible consensus groups.
- Implements asymmetric SER/LOR replication.
- Maintains persistent WALs on every replica.
- Executes committed operations against RocksDB only on SERs.
- Supports leader election and fault recovery.
- Provides strongly consistent reads and writes.
- Supports snapshots and replica synchronization.
- Supports dynamic sharding and minimal-data rebalancing.
- Demonstrates measurable efficiency improvements over conventional symmetric Raft.

**The central objective is to decouple durable consensus-log replication from materialized state execution, reducing redundant storage and computational work without sacrificing distributed consistency, safety, or fault tolerance.**
