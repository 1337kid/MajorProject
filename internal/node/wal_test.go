package node

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestWALReopensHardStateAndUncommittedEntries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "replica", "raft.wal")
	wal, err := OpenWAL(path)
	require.NoError(t, err)
	require.NoError(t, wal.Append(walEntries(1, 1, "one", "two")))
	require.NoError(t, wal.SetHardState(&pb.HardState{Term: new(uint64(2)), Vote: new(uint64(7)), Commit: new(uint64(1))}))
	require.NoError(t, wal.Sync())
	require.NoError(t, wal.Close())

	wal, err = OpenWAL(path)
	require.NoError(t, err)
	defer wal.Close()
	state, confState, err := wal.InitialState()
	require.NoError(t, err)
	require.Equal(t, uint64(2), state.GetTerm())
	require.Equal(t, uint64(7), state.GetVote())
	require.Equal(t, uint64(1), state.GetCommit())
	require.NotNil(t, confState)

	first, err := wal.FirstIndex()
	require.NoError(t, err)
	last, err := wal.LastIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(1), first)
	require.Equal(t, uint64(2), last)
	entries, err := wal.Entries(1, 3, ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, "two", string(entries[1].GetData()))
	require.Equal(t, uint64(1), state.GetCommit(), "uncommitted tail must not be marked committed")
}

func TestWALAppendReplacesConflictingSuffix(t *testing.T) {
	wal := openTestWAL(t)
	require.NoError(t, wal.Append(walEntries(1, 1, "a", "b", "c")))
	require.NoError(t, wal.Append(walEntries(2, 2, "b2", "c2")))
	entries, err := wal.Entries(1, 4, ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b2", "c2"}, entryData(entries))
	require.Equal(t, uint64(2), entries[1].GetTerm())
	require.Equal(t, uint64(3), entries[2].GetIndex())
}

func TestWALRejectsGapsRegressionsAndCommittedReplacement(t *testing.T) {
	wal := openTestWAL(t)
	require.NoError(t, wal.Append(walEntries(2, 1, "a", "b")))
	require.ErrorIs(t, wal.Append(walEntries(2, 4, "gap")), errWALInvalidEntries)
	require.ErrorIs(t, wal.Append(walEntries(1, 2, "term-regression")), errWALInvalidEntries)
	require.NoError(t, wal.SetHardState(&pb.HardState{Term: new(uint64(2)), Commit: new(uint64(1))}))
	require.ErrorIs(t, wal.Append(walEntries(3, 1, "committed-conflict")), errWALInvalidEntries)
}

func TestWALStorageBoundariesAndDefensiveCopies(t *testing.T) {
	wal := openTestWAL(t)
	require.NoError(t, wal.Append(walEntries(1, 1, "a", "b")))

	_, err := wal.Entries(0, 1, ^uint64(0))
	require.ErrorIs(t, err, raft.ErrCompacted)
	_, err = wal.Entries(1, 4, ^uint64(0))
	require.ErrorIs(t, err, raft.ErrUnavailable)
	term, err := wal.Term(0)
	require.NoError(t, err)
	require.Zero(t, term)
	term, err = wal.Term(3)
	require.ErrorIs(t, err, raft.ErrUnavailable)
	require.Zero(t, term)

	entries, err := wal.Entries(1, 3, ^uint64(0))
	require.NoError(t, err)
	entries[0].Data = []byte("mutated")
	entries[1] = &pb.Entry{Index: new(uint64(2)), Data: []byte("replaced")}
	entries = append(entries, &pb.Entry{Index: new(uint64(3))})
	entries, err = wal.Entries(1, 3, ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, entryData(entries))
}

func TestWALTruncatesIncompleteTrailingRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	wal, err := OpenWAL(path)
	require.NoError(t, err)
	require.NoError(t, wal.Append(walEntries(1, 1, "valid")))
	require.NoError(t, wal.Close())
	validSize, err := os.Stat(path)
	require.NoError(t, err)
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = file.Write([]byte{0, 0, 0, 10, walRecordEntries, 0, 0})
	require.NoError(t, err)
	require.NoError(t, file.Close())

	wal, err = OpenWAL(path)
	require.NoError(t, err)
	defer wal.Close()
	recoveredSize, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, validSize.Size(), recoveredSize.Size())
	entries, err := wal.Entries(1, 2, ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, "valid", string(entries[0].GetData()))
}

func TestWALDetectsCompleteRecordCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	wal, err := OpenWAL(path)
	require.NoError(t, err)
	require.NoError(t, wal.Append(walEntries(1, 1, "entry")))
	require.NoError(t, wal.Close())

	content, err := os.ReadFile(path)
	require.NoError(t, err)
	payloadLen := binary.BigEndian.Uint32(content[:walHeaderSize])
	require.Greater(t, payloadLen, uint32(2))
	content[walHeaderSize+1] ^= 0xff
	require.NoError(t, os.WriteFile(path, content, 0o600))

	_, err = OpenWAL(path)
	require.ErrorIs(t, err, errWALCorrupted)
}

func TestWALSnapshotCompactsAndRetainsMatchingSuffix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	wal, err := OpenWAL(path)
	require.NoError(t, err)
	require.NoError(t, wal.Append(walEntries(1, 1, "a", "b", "c")))
	snapshot := &pb.Snapshot{
		Data: []byte("snapshot-data"),
		Metadata: &pb.SnapshotMetadata{
			Index:     new(uint64(2)),
			Term:      new(uint64(1)),
			ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}},
		},
	}
	require.NoError(t, wal.ApplySnapshot(snapshot))
	first, err := wal.FirstIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(3), first)
	term, err := wal.Term(2)
	require.NoError(t, err)
	require.Equal(t, uint64(1), term)
	entries, err := wal.Entries(3, 4, ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, "c", string(entries[0].GetData()))
	require.NoError(t, wal.Close())

	wal, err = OpenWAL(path)
	require.NoError(t, err)
	defer wal.Close()
	gotSnapshot, err := wal.Snapshot()
	require.NoError(t, err)
	wantSnapshot := pb.EnsureSnapshot(proto.Clone(snapshot).(*pb.Snapshot))
	require.True(t, proto.Equal(wantSnapshot, gotSnapshot))
	first, err = wal.FirstIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(3), first)
	entries, err = wal.Entries(3, 4, ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, "c", string(entries[0].GetData()))
}

func TestWALStorageContract(t *testing.T) {
	var storage raft.Storage = openTestWAL(t)
	hard, conf, err := storage.InitialState()
	require.NoError(t, err)
	require.Nil(t, hard)
	require.NotNil(t, conf)
	snapshot, err := storage.Snapshot()
	require.NoError(t, err)
	require.NotNil(t, snapshot.GetMetadata())
}

func TestWALBootstrapSnapshotAtIndexZero(t *testing.T) {
	wal := openTestWAL(t)
	snapshot := &pb.Snapshot{
		Metadata: &pb.SnapshotMetadata{
			ConfState: &pb.ConfState{Voters: []uint64{1, 2}},
		},
	}
	require.NoError(t, wal.ApplySnapshot(snapshot))
	hard, confState, err := wal.InitialState()
	require.NoError(t, err)
	require.Nil(t, hard)
	require.Equal(t, []uint64{1, 2}, confState.GetVoters())
}

func openTestWAL(t *testing.T) *WAL {
	t.Helper()
	wal, err := OpenWAL(filepath.Join(t.TempDir(), "raft.wal"))
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, wal.Close())
	})
	return wal
}

func walEntries(term, first uint64, data ...string) []*pb.Entry {
	entries := make([]*pb.Entry, len(data))
	for i, value := range data {
		index := first + uint64(i)
		entryTerm := term
		entries[i] = &pb.Entry{Index: &index, Term: &entryTerm, Data: []byte(value)}
	}
	return entries
}

func entryData(entries []*pb.Entry) []string {
	out := make([]string, len(entries))
	for i, entry := range entries {
		out[i] = string(entry.GetData())
	}
	return out
}

func TestWALRecoveryRejectsCorruptRecordsRatherThanSilentlyDropping(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	wal, err := OpenWAL(path)
	require.NoError(t, err)
	require.NoError(t, wal.SetHardState(&pb.HardState{Term: new(uint64(1)), Commit: new(uint64(3))}))
	require.NoError(t, wal.Close())

	_, err = OpenWAL(path)
	require.True(t, errors.Is(err, errWALCorrupted))
}
