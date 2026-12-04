// Package storage provides a persistent key-value storage abstraction over
// RocksDB for State-Executing Replicas (SERs) in ALO-Consensus.
//
// Durability notes:
//   - RocksDB's internal Write-Ahead Log (WAL) is kept enabled by default
//     (WriteOptions.DisableWAL = false) so that writes are recoverable from
//     RocksDB's WAL across process crashes even before memtables flush to SSTs.
//   - Setting Config.SyncWrites = true enables synchronous WAL flushes
//     (WriteOptions.SetSync(true)) on every write/batch at higher latency cost.
//   - The consensus WAL (replicated Raft log) and RocksDB's internal WAL are
//     distinct logs. Applied-index metadata is persisted atomically alongside
//     state-machine mutations in the same RocksDB WriteBatch so recovery can
//     safely resume from last_applied + 1 without duplicate or skipped entries.
package storage

import "errors"

var (
	// ErrNotFound is returned by Get when the requested key does not exist.
	ErrNotFound = errors.New("storage: key not found")

	// ErrClosed is returned when an operation is attempted on a closed database.
	ErrClosed = errors.New("storage: database is closed")

	// ErrInvalidOperation is returned when a batch or operation is malformed.
	ErrInvalidOperation = errors.New("storage: invalid operation")

	// ErrInvalidAppliedIndex is returned when ApplyBatch is called with an
	// index that is zero or not strictly greater than the current applied index.
	ErrInvalidAppliedIndex = errors.New("storage: applied index must advance monotonically")

	// ErrInvalidPath is returned when a required filesystem path is empty or invalid.
	ErrInvalidPath = errors.New("storage: invalid path")
)

// Config configures a RocksDBStorage instance.
type Config struct {
	// Dir is the filesystem directory where RocksDB stores its files.
	Dir string

	// SyncWrites forces fsync on RocksDB's internal WAL for every write and
	// batch when true. When false, RocksDB still writes to its internal WAL
	// (DisableWAL remains false), relying on OS page-cache durability and
	// background flushing.
	SyncWrites bool

	// MustExist, when true, prevents creating a new database if Dir does not
	// already contain one.
	MustExist bool
}

// SnapshotMetadata records the Raft log boundary corresponding to a RocksDB
// checkpoint or restored state.
type SnapshotMetadata struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
}

// Storage is the RocksDB-agnostic persistence interface used by SER state
// machines to maintain materialized key-value state and recovery metadata.
type Storage interface {
	Get(key []byte) ([]byte, error)
	Put(key, value []byte) error
	Delete(key []byte) error
	WriteBatch(ops []Operation) error
	ApplyBatch(ops []Operation, appliedIndex uint64) error
	AppliedIndex() (uint64, error)
	SnapshotMeta() (SnapshotMetadata, error)
	CreateCheckpoint(dir string, meta SnapshotMetadata) error
	Close() error
}
