package storage_test

import (
	"path/filepath"
	"testing"

	"github.com/1337kid/MajorProject/internal/storage"
	"github.com/stretchr/testify/require"
)

func openTestDB(t *testing.T, dir string) *storage.RocksDBStorage {
	t.Helper()
	db, err := storage.Open(storage.Config{Dir: dir})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = db.Close()
	})
	return db
}

func TestDatabaseInitializationAndIndependentInstances(t *testing.T) {
	dir1 := filepath.Join(t.TempDir(), "ser1")
	dir2 := filepath.Join(t.TempDir(), "ser2")

	db1 := openTestDB(t, dir1)
	db2 := openTestDB(t, dir2)

	// Compile-time check that RocksDBStorage satisfies Storage.
	var _ storage.Storage = db1

	require.NoError(t, db1.Put([]byte("k"), []byte("from-ser1")))
	require.NoError(t, db2.Put([]byte("k"), []byte("from-ser2")))

	v1, err := db1.Get([]byte("k"))
	require.NoError(t, err)
	require.Equal(t, []byte("from-ser1"), v1)

	v2, err := db2.Get([]byte("k"))
	require.NoError(t, err)
	require.Equal(t, []byte("from-ser2"), v2)

	// MustExist on non-existent path must fail.
	missingDir := filepath.Join(t.TempDir(), "does-not-exist")
	_, err = storage.Open(storage.Config{Dir: missingDir, MustExist: true})
	require.Error(t, err)

	// Empty path must fail with ErrInvalidPath.
	_, err = storage.Open(storage.Config{})
	require.ErrorIs(t, err, storage.ErrInvalidPath)
}

func TestPutGetUpdateDeleteAndMissingKeys(t *testing.T) {
	db := openTestDB(t, filepath.Join(t.TempDir(), "kv"))

	// Missing key returns ErrNotFound.
	_, err := db.Get([]byte("missing"))
	require.ErrorIs(t, err, storage.ErrNotFound)

	// Put and Get.
	require.NoError(t, db.Put([]byte("name"), []byte("Alice")))
	val, err := db.Get([]byte("name"))
	require.NoError(t, err)
	require.Equal(t, []byte("Alice"), val)

	// Empty value is preserved distinctly from ErrNotFound.
	require.NoError(t, db.Put([]byte("empty"), []byte{}))
	emptyVal, err := db.Get([]byte("empty"))
	require.NoError(t, err)
	require.NotNil(t, emptyVal)
	require.Empty(t, emptyVal)

	// Update existing key.
	require.NoError(t, db.Put([]byte("name"), []byte("Bob")))
	val, err = db.Get([]byte("name"))
	require.NoError(t, err)
	require.Equal(t, []byte("Bob"), val)

	// Delete existing key.
	require.NoError(t, db.Delete([]byte("name")))
	_, err = db.Get([]byte("name"))
	require.ErrorIs(t, err, storage.ErrNotFound)

	// Deleting a non-existent key succeeds as a no-op.
	require.NoError(t, db.Delete([]byte("never-existed")))
}

func TestWriteBatchAtomicity(t *testing.T) {
	db := openTestDB(t, filepath.Join(t.TempDir(), "batch"))

	require.NoError(t, db.Put([]byte("k1"), []byte("initial1")))
	require.NoError(t, db.Put([]byte("k2"), []byte("initial2")))

	// Valid batch: update k1, delete k2, insert k3.
	err := db.WriteBatch([]storage.Operation{
		storage.PutOp([]byte("k1"), []byte("updated1")),
		storage.DeleteOp([]byte("k2")),
		storage.PutOp([]byte("k3"), []byte("created3")),
	})
	require.NoError(t, err)

	v1, err := db.Get([]byte("k1"))
	require.NoError(t, err)
	require.Equal(t, []byte("updated1"), v1)

	_, err = db.Get([]byte("k2"))
	require.ErrorIs(t, err, storage.ErrNotFound)

	v3, err := db.Get([]byte("k3"))
	require.NoError(t, err)
	require.Equal(t, []byte("created3"), v3)

	// Invalid operation in batch must reject the entire batch without partial writes.
	err = db.WriteBatch([]storage.Operation{
		storage.PutOp([]byte("k4"), []byte("should-not-exist")),
		{Type: storage.OpType(99), Key: []byte("bad")},
	})
	require.ErrorIs(t, err, storage.ErrInvalidOperation)

	_, err = db.Get([]byte("k4"))
	require.ErrorIs(t, err, storage.ErrNotFound)
}

func TestPersistenceAcrossReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "persist")

	db, err := storage.Open(storage.Config{Dir: dir, SyncWrites: true})
	require.NoError(t, err)

	require.NoError(t, db.Put([]byte("alpha"), []byte("1")))
	require.NoError(t, db.Put([]byte("beta"), []byte("2")))
	require.NoError(t, db.Delete([]byte("alpha")))
	require.NoError(t, db.Close())

	reopened, err := storage.Open(storage.Config{Dir: dir, MustExist: true})
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()

	_, err = reopened.Get([]byte("alpha"))
	require.ErrorIs(t, err, storage.ErrNotFound)

	val, err := reopened.Get([]byte("beta"))
	require.NoError(t, err)
	require.Equal(t, []byte("2"), val)
}

func TestAppliedIndexPersistenceAndStateMachineRecovery(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "recovery")
	decoder := storage.JSONEntryDecoder{}

	db, err := storage.Open(storage.Config{Dir: dir})
	require.NoError(t, err)

	idx, err := db.AppliedIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(0), idx)

	applier, err := storage.NewStateMachineApplier(db, decoder)
	require.NoError(t, err)

	p1, err := decoder.Encode([]storage.Operation{storage.PutOp([]byte("k1"), []byte("v1"))})
	require.NoError(t, err)
	p2, err := decoder.Encode([]storage.Operation{
		storage.PutOp([]byte("k2"), []byte("v2")),
		storage.DeleteOp([]byte("k1")),
	})
	require.NoError(t, err)

	// Apply index 1 (normal), index 2 (empty NOOP payload), index 3 (normal).
	require.NoError(t, applier.ApplyEntries([]storage.CommittedEntry{
		{Index: 1, Term: 1, Data: p1},
		{Index: 2, Term: 1, Data: nil},
		{Index: 3, Term: 1, Data: p2},
	}))

	idx, err = db.AppliedIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(3), idx)

	// Direct ApplyBatch with stale or zero index must fail.
	require.ErrorIs(t, db.ApplyBatch(nil, 0), storage.ErrInvalidAppliedIndex)
	require.ErrorIs(t, db.ApplyBatch(nil, 3), storage.ErrInvalidAppliedIndex)

	require.NoError(t, db.Close())

	// Simulate crash recovery: reopen DB and replay overlapping committed entries.
	reopened, err := storage.Open(storage.Config{Dir: dir, MustExist: true})
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()

	idx, err = reopened.AppliedIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(3), idx)

	applier2, err := storage.NewStateMachineApplier(reopened, decoder)
	require.NoError(t, err)

	// Entry 3 deleted k1; if entry 1 were re-applied on recovery it would resurrect k1.
	// Entry 4 adds k3.
	p4, err := decoder.Encode([]storage.Operation{storage.PutOp([]byte("k3"), []byte("v3"))})
	require.NoError(t, err)

	require.NoError(t, applier2.ApplyEntries([]storage.CommittedEntry{
		{Index: 1, Term: 1, Data: p1},
		{Index: 3, Term: 1, Data: p2},
		{Index: 4, Term: 2, Data: p4},
	}))

	_, err = reopened.Get([]byte("k1"))
	require.ErrorIs(t, err, storage.ErrNotFound)

	v2, err := reopened.Get([]byte("k2"))
	require.NoError(t, err)
	require.Equal(t, []byte("v2"), v2)

	v3, err := reopened.Get([]byte("k3"))
	require.NoError(t, err)
	require.Equal(t, []byte("v3"), v3)

	idx, err = reopened.AppliedIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(4), idx)
}

func TestCheckpointCreationAndRestoration(t *testing.T) {
	baseDir := t.TempDir()
	primaryDir := filepath.Join(baseDir, "primary-ser")
	checkpointDir := filepath.Join(baseDir, "checkpoints", "snap-10")
	restoredDir := filepath.Join(baseDir, "restored-ser")

	primary := openTestDB(t, primaryDir)
	require.NoError(t, primary.ApplyBatch([]storage.Operation{
		storage.PutOp([]byte("user:1"), []byte("alice")),
		storage.PutOp([]byte("user:2"), []byte("bob")),
	}, 10))

	wantMeta := storage.SnapshotMetadata{Index: 10, Term: 3}
	require.NoError(t, primary.CreateCheckpoint(checkpointDir, wantMeta))

	// Mutate primary after checkpoint; restored DB must reflect the checkpoint state only.
	require.NoError(t, primary.ApplyBatch([]storage.Operation{
		storage.PutOp([]byte("user:1"), []byte("mutated")),
		storage.PutOp([]byte("user:3"), []byte("charlie")),
	}, 11))

	metaFromFile, err := storage.ReadCheckpointMeta(checkpointDir)
	require.NoError(t, err)
	require.Equal(t, wantMeta, metaFromFile)

	// Restore into a new SER directory.
	require.NoError(t, storage.RestoreFromCheckpoint(checkpointDir, restoredDir))

	restored := openTestDB(t, restoredDir)
	idx, err := restored.AppliedIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(10), idx)

	snapMeta, err := restored.SnapshotMeta()
	require.NoError(t, err)
	require.Equal(t, wantMeta, snapMeta)

	u1, err := restored.Get([]byte("user:1"))
	require.NoError(t, err)
	require.Equal(t, []byte("alice"), u1)

	u2, err := restored.Get([]byte("user:2"))
	require.NoError(t, err)
	require.Equal(t, []byte("bob"), u2)

	_, err = restored.Get([]byte("user:3"))
	require.ErrorIs(t, err, storage.ErrNotFound)

	// Restoring from a missing checkpoint directory returns an error.
	err = storage.RestoreFromCheckpoint(filepath.Join(baseDir, "missing-cp"), filepath.Join(baseDir, "unused"))
	require.Error(t, err)
}

func TestErrorHandlingAndResourceCleanup(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cleanup")
	db, err := storage.Open(storage.Config{Dir: dir})
	require.NoError(t, err)

	// Empty keys are rejected.
	require.ErrorIs(t, db.Put(nil, []byte("v")), storage.ErrInvalidOperation)
	_, err = db.Get(nil)
	require.ErrorIs(t, err, storage.ErrInvalidOperation)
	require.ErrorIs(t, db.Delete(nil), storage.ErrInvalidOperation)
	require.ErrorIs(t, db.CreateCheckpoint("", storage.SnapshotMetadata{}), storage.ErrInvalidPath)

	// Close is idempotent.
	require.NoError(t, db.Close())
	require.NoError(t, db.Close())

	// All operations after Close return ErrClosed.
	_, err = db.Get([]byte("k"))
	require.ErrorIs(t, err, storage.ErrClosed)
	require.ErrorIs(t, db.Put([]byte("k"), []byte("v")), storage.ErrClosed)
	require.ErrorIs(t, db.Delete([]byte("k")), storage.ErrClosed)
	require.ErrorIs(t, db.WriteBatch([]storage.Operation{storage.PutOp([]byte("k"), []byte("v"))}), storage.ErrClosed)
	require.ErrorIs(t, db.ApplyBatch(nil, 1), storage.ErrClosed)
	_, err = db.AppliedIndex()
	require.ErrorIs(t, err, storage.ErrClosed)
	_, err = db.SnapshotMeta()
	require.ErrorIs(t, err, storage.ErrClosed)
	_, _, err = db.ClientSession(1)
	require.ErrorIs(t, err, storage.ErrClosed)
	require.ErrorIs(t, db.CreateCheckpoint(filepath.Join(t.TempDir(), "cp"), storage.SnapshotMetadata{}), storage.ErrClosed)
}

func TestClientSessionDeduplicationAndPersistence(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "dedup")
	db, err := storage.Open(storage.Config{Dir: dir})
	require.NoError(t, err)

	// Zero client ID yields no session without error.
	_, found, err := db.ClientSession(0)
	require.NoError(t, err)
	require.False(t, found)

	// Mismatched (clientID, sequenceNum) is rejected.
	_, _, err = db.ApplyBatchWithSession(nil, 1, 10, 0)
	require.ErrorIs(t, err, storage.ErrInvalidClientSession)
	_, _, err = db.ApplyBatchWithSession(nil, 1, 0, 1)
	require.ErrorIs(t, err, storage.ErrInvalidClientSession)

	// Client 100 seq 1: PUT k=v1 at index 1.
	sess, status, err := db.ApplyBatchWithSession(
		[]storage.Operation{storage.PutOp([]byte("k"), []byte("v1"))},
		1, 100, 1,
	)
	require.NoError(t, err)
	require.Equal(t, storage.SessionNew, status)
	require.Equal(t, storage.ClientSession{LastSeq: 1, AppliedIndex: 1}, sess)

	// Client 100 seq 2: DELETE k at index 2.
	sess, status, err = db.ApplyBatchWithSession(
		[]storage.Operation{storage.DeleteOp([]byte("k"))},
		2, 100, 2,
	)
	require.NoError(t, err)
	require.Equal(t, storage.SessionNew, status)
	require.Equal(t, storage.ClientSession{LastSeq: 2, AppliedIndex: 2}, sess)

	// Duplicate retry of seq 2 (if somehow committed at index 3 with PUT): must NOT mutate KV!
	sess, status, err = db.ApplyBatchWithSession(
		[]storage.Operation{storage.PutOp([]byte("k"), []byte("resurrected"))},
		3, 100, 2,
	)
	require.NoError(t, err)
	require.Equal(t, storage.SessionDuplicate, status)
	require.Equal(t, storage.ClientSession{LastSeq: 2, AppliedIndex: 2}, sess)

	_, err = db.Get([]byte("k"))
	require.ErrorIs(t, err, storage.ErrNotFound)
	idx, err := db.AppliedIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(3), idx)

	// Stale seq 1 at index 4: must NOT mutate KV!
	sess, status, err = db.ApplyBatchWithSession(
		[]storage.Operation{storage.PutOp([]byte("k"), []byte("stale-v1"))},
		4, 100, 1,
	)
	require.NoError(t, err)
	require.Equal(t, storage.SessionStale, status)
	require.Equal(t, storage.ClientSession{LastSeq: 2, AppliedIndex: 2}, sess)
	_, err = db.Get([]byte("k"))
	require.ErrorIs(t, err, storage.ErrNotFound)

	// Reopen and verify client session survives restart.
	require.NoError(t, db.Close())
	reopened, err := storage.Open(storage.Config{Dir: dir, MustExist: true})
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()

	gotSess, found, err := reopened.ClientSession(100)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, storage.ClientSession{LastSeq: 2, AppliedIndex: 2}, gotSess)

	// Another client (200) is independent.
	sess, status, err = reopened.ApplyBatchWithSession(
		[]storage.Operation{storage.PutOp([]byte("k"), []byte("v2"))},
		5, 200, 1,
	)
	require.NoError(t, err)
	require.Equal(t, storage.SessionNew, status)
	require.Equal(t, storage.ClientSession{LastSeq: 1, AppliedIndex: 5}, sess)
}
