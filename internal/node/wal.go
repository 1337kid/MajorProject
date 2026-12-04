package node

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	walRecordHardState byte = iota + 1
	walRecordEntries
	walRecordSnapshot

	walHeaderSize    = 8
	walChecksumSize  = 4
	walMaxRecordSize = 64 << 20
)

var (
	walCRC                 = crc32.MakeTable(crc32.Castagnoli)
	errWALClosed           = errors.New("node: WAL is closed")
	errWALCorrupted        = errors.New("node: WAL is corrupted")
	errWALInvalidHardState = errors.New("node: invalid HardState")
	errWALInvalidEntries   = errors.New("node: invalid log entries")
)

// WAL is a file-backed consensus log implementing both node persistence
// interfaces and raft.Storage. It is shared by SERs and LORs and never
// interacts with the state machine.
//
// Records are [uint32 payload length][complemented length][type + payload]
// [uint32 CRC32C]. The checksum covers the header, type, and payload. A partial
// final frame is truncated on recovery; corrupt complete frames fail open.
type WAL struct {
	mu       sync.Mutex
	file     *os.File
	entries  []*pb.Entry
	hard     *pb.HardState
	snapshot *pb.Snapshot
	failed   error
	closed   bool
}

var (
	_ DurableLog      = (*WAL)(nil)
	_ SnapshotStorage = (*WAL)(nil)
	_ raft.Storage    = (*WAL)(nil)
)

// OpenWAL opens or creates a WAL file at path and recovers its records.
func OpenWAL(path string) (*WAL, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return nil, fmt.Errorf("create WAL directory: %w", err)
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open WAL: %w", err)
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("open WAL directory: %w", err)
	}
	if err := dir.Sync(); err != nil {
		_ = dir.Close()
		_ = file.Close()
		return nil, fmt.Errorf("sync WAL directory: %w", err)
	}
	if err := dir.Close(); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("close WAL directory: %w", err)
	}
	w := &WAL{
		file:    file,
		entries: []*pb.Entry{{}},
	}
	if err := w.recover(); err != nil {
		_ = file.Close()
		return nil, err
	}
	return w, nil
}

// SetHardState appends HardState to the WAL. Sync makes it durable.
func (w *WAL) SetHardState(st *pb.HardState) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.usable(); err != nil {
		return err
	}
	if st == nil {
		return nil
	}
	if err := w.validateHardState(st); err != nil {
		return err
	}
	data, err := proto.Marshal(st)
	if err != nil {
		return fmt.Errorf("marshal HardState: %w", err)
	}
	if err := w.appendRecord(walRecordHardState, data); err != nil {
		return err
	}
	w.hard = proto.Clone(st).(*pb.HardState)
	return nil
}

// Append appends consecutive entries, replacing any conflicting suffix.
func (w *WAL) Append(entries []*pb.Entry) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.usable(); err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}
	next, err := w.replacedEntries(entries)
	if err != nil {
		return err
	}
	if len(next) == 0 {
		return nil
	}
	data, err := marshalEntryBatch(next)
	if err != nil {
		return err
	}
	if err := w.appendRecord(walRecordEntries, data); err != nil {
		return err
	}
	start := next[0].GetIndex() - w.entries[0].GetIndex()
	w.entries = append(w.entries[:start:start], cloneEntries(next)...)
	return nil
}

// Sync synchronizes all preceding WAL writes to stable storage.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.usable(); err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		w.failed = fmt.Errorf("sync WAL: %w", err)
		return w.failed
	}
	return nil
}

// ApplySnapshot persists snapshot metadata/data and compacts entries through
// the snapshot index. Entries after the boundary are retained only when the
// local boundary term matches the snapshot term.
func (w *WAL) ApplySnapshot(snapshot *pb.Snapshot) error {
	if snapshot == nil || snapshot.GetMetadata() == nil {
		return fmt.Errorf("%w: missing snapshot metadata", errWALInvalidEntries)
	}
	snapshot = pb.EnsureSnapshot(proto.Clone(snapshot).(*pb.Snapshot))
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.usable(); err != nil {
		return err
	}
	index := snapshot.GetMetadata().GetIndex()
	term := snapshot.GetMetadata().GetTerm()
	if w.snapshot != nil && index <= w.snapshot.GetMetadata().GetIndex() {
		if index == w.snapshot.GetMetadata().GetIndex() && proto.Equal(snapshot, w.snapshot) {
			return nil
		}
		return raft.ErrSnapOutOfDate
	}
	if index == 0 && w.lastIndex() != 0 {
		return fmt.Errorf("%w: bootstrap snapshot requires an empty log", errWALInvalidEntries)
	}
	if index > 0 && term == 0 {
		return fmt.Errorf("%w: non-bootstrap snapshot has zero term", errWALInvalidEntries)
	}
	if index < w.entries[0].GetIndex() {
		return raft.ErrCompacted
	}
	if index <= w.lastIndex() &&
		w.entries[index-w.entries[0].GetIndex()].GetTerm() != term &&
		w.hard != nil && w.hard.GetCommit() > index {
		return fmt.Errorf("%w: snapshot would discard committed entries after index %d", errWALInvalidEntries, index)
	}
	data, err := proto.Marshal(snapshot)
	if err != nil {
		return fmt.Errorf("marshal snapshot: %w", err)
	}
	if err := w.appendRecord(walRecordSnapshot, data); err != nil {
		return err
	}
	w.applySnapshot(snapshot, index, term)
	return nil
}

// InitialState returns recovered HardState and snapshot ConfState.
func (w *WAL) InitialState() (*pb.HardState, *pb.ConfState, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.usable(); err != nil {
		return nil, nil, err
	}
	var hard *pb.HardState
	if w.hard != nil {
		hard = proto.Clone(w.hard).(*pb.HardState)
	}
	confState := pb.EnsureConfState(nil)
	if w.snapshot != nil {
		confState = proto.Clone(pb.EnsureConfState(w.snapshot.GetMetadata().GetConfState())).(*pb.ConfState)
	}
	return hard, confState, nil
}

// Entries returns immutable copies of the requested consecutive range.
func (w *WAL) Entries(lo, hi, maxSize uint64) ([]*pb.Entry, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.usable(); err != nil {
		return nil, err
	}
	first := w.entries[0].GetIndex() + 1
	last := w.lastIndex()
	if lo > hi {
		return nil, fmt.Errorf("node: invalid entry range [%d,%d)", lo, hi)
	}
	if lo < first {
		return nil, raft.ErrCompacted
	}
	if hi > last && hi-last > 1 {
		return nil, raft.ErrUnavailable
	}
	if lo == hi {
		return []*pb.Entry{}, nil
	}
	start := lo - w.entries[0].GetIndex()
	end := hi - w.entries[0].GetIndex()
	out := make([]*pb.Entry, 0, end-start)
	size := uint64(0)
	for _, entry := range w.entries[start:end] {
		entrySize := uint64(proto.Size(entry))
		if len(out) > 0 && (size > maxSize || entrySize > maxSize-size) {
			break
		}
		out = append(out, proto.Clone(entry).(*pb.Entry))
		size += entrySize
		if len(out) == 1 && size > maxSize {
			break
		}
	}
	return out, nil
}

// Term returns the term at i, including the retained snapshot boundary term.
func (w *WAL) Term(i uint64) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.usable(); err != nil {
		return 0, err
	}
	offset := w.entries[0].GetIndex()
	if i < offset {
		return 0, raft.ErrCompacted
	}
	if i-offset >= uint64(len(w.entries)) {
		return 0, raft.ErrUnavailable
	}
	return w.entries[i-offset].GetTerm(), nil
}

// LastIndex returns the last persisted log index, not HardState.Commit.
func (w *WAL) LastIndex() (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.usable(); err != nil {
		return 0, err
	}
	return w.lastIndex(), nil
}

// FirstIndex returns the first index available through Entries.
func (w *WAL) FirstIndex() (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.usable(); err != nil {
		return 0, err
	}
	return w.entries[0].GetIndex() + 1, nil
}

// Snapshot returns the latest persisted snapshot.
func (w *WAL) Snapshot() (*pb.Snapshot, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.usable(); err != nil {
		return nil, err
	}
	if w.snapshot == nil {
		return proto.Clone(pb.EnsureSnapshot(nil)).(*pb.Snapshot), nil
	}
	return proto.Clone(w.snapshot).(*pb.Snapshot), nil
}

// Close closes the WAL. Calling Close more than once is safe.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	var syncErr error
	if w.failed == nil {
		syncErr = w.file.Sync()
	}
	closeErr := w.file.Close()
	if syncErr != nil {
		return fmt.Errorf("sync WAL on close: %w", syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close WAL: %w", closeErr)
	}
	return nil
}

func (w *WAL) usable() error {
	if w.closed {
		return errWALClosed
	}
	if w.failed != nil {
		return w.failed
	}
	return nil
}

func (w *WAL) validateHardState(st *pb.HardState) error {
	if w.hard == nil {
		return nil
	}
	if st.GetTerm() < w.hard.GetTerm() || st.GetCommit() < w.hard.GetCommit() {
		return fmt.Errorf("%w: term or commit regressed", errWALInvalidHardState)
	}
	if st.GetTerm() == w.hard.GetTerm() && w.hard.GetVote() != 0 && st.GetVote() != w.hard.GetVote() {
		return fmt.Errorf("%w: vote changed within term %d", errWALInvalidHardState, st.GetTerm())
	}
	return nil
}

func (w *WAL) replacedEntries(entries []*pb.Entry) ([]*pb.Entry, error) {
	for i, entry := range entries {
		if entry == nil || entry.GetIndex() == 0 || entry.GetTerm() == 0 {
			return nil, fmt.Errorf("%w: nil entry or zero index/term", errWALInvalidEntries)
		}
		if i > 0 && (entries[i-1].GetIndex() == ^uint64(0) || entry.GetIndex() != entries[i-1].GetIndex()+1) {
			return nil, fmt.Errorf("%w: entries are not contiguous", errWALInvalidEntries)
		}
	}
	firstAvailable := w.entries[0].GetIndex() + 1
	first := entries[0].GetIndex()
	last := entries[len(entries)-1].GetIndex()
	if last < firstAvailable {
		return nil, nil
	}
	if first < firstAvailable {
		entries = entries[firstAvailable-first:]
		first = firstAvailable
	}
	lastIndex := w.lastIndex()
	if first > lastIndex && first-lastIndex > 1 {
		return nil, fmt.Errorf("%w: gap after index %d", errWALInvalidEntries, lastIndex)
	}
	previousTerm := uint64(0)
	if first > 0 {
		previousTerm = w.entries[first-w.entries[0].GetIndex()-1].GetTerm()
	}
	for _, entry := range entries {
		if entry.GetTerm() < previousTerm {
			return nil, fmt.Errorf("%w: term regressed at index %d", errWALInvalidEntries, entry.GetIndex())
		}
		previousTerm = entry.GetTerm()
		if w.hard != nil && entry.GetIndex() <= w.hard.GetCommit() && entry.GetIndex() <= lastIndex {
			old := w.entries[entry.GetIndex()-w.entries[0].GetIndex()]
			if !equalEntry(old, entry) {
				return nil, fmt.Errorf("%w: attempted to replace committed index %d", errWALInvalidEntries, entry.GetIndex())
			}
		}
	}
	return cloneEntries(entries), nil
}

func (w *WAL) appendRecord(recordType byte, data []byte) error {
	payloadLen := len(data) + 1
	if payloadLen > walMaxRecordSize {
		return fmt.Errorf("node: WAL record too large: %d bytes", payloadLen)
	}
	record := make([]byte, walHeaderSize+payloadLen+walChecksumSize)
	binary.BigEndian.PutUint32(record[:walHeaderSize], uint32(payloadLen))
	binary.BigEndian.PutUint32(record[4:walHeaderSize], ^uint32(payloadLen))
	record[walHeaderSize] = recordType
	copy(record[walHeaderSize+1:], data)
	checksumOffset := walHeaderSize + payloadLen
	binary.BigEndian.PutUint32(record[checksumOffset:], crc32.Checksum(record[:checksumOffset], walCRC))
	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		w.failed = fmt.Errorf("seek WAL: %w", err)
		return w.failed
	}
	if err := writeAll(w.file, record); err != nil {
		w.failed = fmt.Errorf("write WAL: %w", err)
		return w.failed
	}
	return nil
}

func (w *WAL) recover() error {
	info, err := w.file.Stat()
	if err != nil {
		return fmt.Errorf("stat WAL: %w", err)
	}
	size := info.Size()
	offset := int64(0)
	for offset < size {
		remaining := size - offset
		if remaining < walHeaderSize {
			if err := w.truncateTail(offset); err != nil {
				return err
			}
			break
		}
		header := make([]byte, walHeaderSize)
		if _, err := w.file.ReadAt(header, offset); err != nil {
			return fmt.Errorf("read WAL header: %w", err)
		}
		payloadLen := binary.BigEndian.Uint32(header)
		if binary.BigEndian.Uint32(header[4:]) != ^payloadLen {
			return fmt.Errorf("%w: invalid length complement at offset %d", errWALCorrupted, offset)
		}
		if payloadLen == 0 || payloadLen > walMaxRecordSize {
			return fmt.Errorf("%w: invalid record length %d at offset %d", errWALCorrupted, payloadLen, offset)
		}
		frameLen := int64(walHeaderSize) + int64(payloadLen) + walChecksumSize
		if frameLen > remaining {
			if err := w.truncateTail(offset); err != nil {
				return err
			}
			break
		}
		frame := make([]byte, int(frameLen))
		if _, err := w.file.ReadAt(frame, offset); err != nil {
			return fmt.Errorf("read WAL record: %w", err)
		}
		checksumOffset := walHeaderSize + int(payloadLen)
		wantCRC := binary.BigEndian.Uint32(frame[checksumOffset:])
		gotCRC := crc32.Checksum(frame[:checksumOffset], walCRC)
		if wantCRC != gotCRC {
			return fmt.Errorf("%w: checksum mismatch at offset %d", errWALCorrupted, offset)
		}
		if err := w.replayRecord(frame[walHeaderSize], frame[walHeaderSize+1:checksumOffset]); err != nil {
			return fmt.Errorf("%w: record at offset %d: %v", errWALCorrupted, offset, err)
		}
		offset += frameLen
	}
	if w.hard != nil && w.hard.GetCommit() > w.lastIndex() {
		return fmt.Errorf("%w: HardState commit %d exceeds last index %d", errWALCorrupted, w.hard.GetCommit(), w.lastIndex())
	}
	_, err = w.file.Seek(0, io.SeekEnd)
	return err
}

func (w *WAL) truncateTail(offset int64) error {
	if err := w.file.Truncate(offset); err != nil {
		return fmt.Errorf("truncate incomplete WAL tail: %w", err)
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("sync truncated WAL: %w", err)
	}
	return nil
}

func (w *WAL) replayRecord(recordType byte, data []byte) error {
	switch recordType {
	case walRecordHardState:
		var st pb.HardState
		if err := proto.Unmarshal(data, &st); err != nil {
			return err
		}
		if err := w.validateHardState(&st); err != nil {
			return err
		}
		w.hard = proto.Clone(&st).(*pb.HardState)
	case walRecordEntries:
		entries, err := unmarshalEntryBatch(data)
		if err != nil {
			return err
		}
		next, err := w.replacedEntries(entries)
		if err != nil {
			return err
		}
		if len(next) != 0 {
			start := next[0].GetIndex() - w.entries[0].GetIndex()
			w.entries = append(w.entries[:start:start], cloneEntries(next)...)
		}
	case walRecordSnapshot:
		var snapshot pb.Snapshot
		if err := proto.Unmarshal(data, &snapshot); err != nil {
			return err
		}
		if snapshot.GetMetadata() == nil {
			return fmt.Errorf("invalid snapshot")
		}
		index := snapshot.GetMetadata().GetIndex()
		if index > 0 && snapshot.GetMetadata().GetTerm() == 0 {
			return fmt.Errorf("non-bootstrap snapshot has zero term")
		}
		if index < w.entries[0].GetIndex() {
			return fmt.Errorf("snapshot index precedes compacted log")
		}
		if w.snapshot != nil && index <= w.snapshot.GetMetadata().GetIndex() {
			return fmt.Errorf("snapshot index did not advance")
		}
		w.applySnapshot(&snapshot, index, snapshot.GetMetadata().GetTerm())
	default:
		return fmt.Errorf("unknown record type %d", recordType)
	}
	return nil
}

func (w *WAL) applySnapshot(snapshot *pb.Snapshot, index, term uint64) {
	var retained []*pb.Entry
	if index >= w.entries[0].GetIndex() && index-w.entries[0].GetIndex() < uint64(len(w.entries)) &&
		w.entries[index-w.entries[0].GetIndex()].GetTerm() == term {
		start := index - w.entries[0].GetIndex()
		retained = cloneEntries(w.entries[start+1:])
	} else if index < w.entries[0].GetIndex() || index > w.lastIndex() {
		retained = nil
	}
	dummy := &pb.Entry{Index: new(index), Term: new(term)}
	w.entries = append([]*pb.Entry{dummy}, retained...)
	w.snapshot = proto.Clone(snapshot).(*pb.Snapshot)
}

func (w *WAL) lastIndex() uint64 {
	return w.entries[0].GetIndex() + uint64(len(w.entries)) - 1
}

func marshalEntryBatch(entries []*pb.Entry) ([]byte, error) {
	if uint64(len(entries)) > uint64(^uint32(0)) {
		return nil, fmt.Errorf("%w: too many entries", errWALInvalidEntries)
	}
	data := make([]byte, 4)
	binary.BigEndian.PutUint32(data, uint32(len(entries)))
	for _, entry := range entries {
		encoded, err := proto.Marshal(entry)
		if err != nil {
			return nil, fmt.Errorf("marshal entry: %w", err)
		}
		if len(data)+4+len(encoded) > walMaxRecordSize-1 {
			return nil, fmt.Errorf("node: WAL entry batch too large")
		}
		var length [4]byte
		binary.BigEndian.PutUint32(length[:], uint32(len(encoded)))
		data = append(data, length[:]...)
		data = append(data, encoded...)
	}
	return data, nil
}

func unmarshalEntryBatch(data []byte) ([]*pb.Entry, error) {
	if len(data) < 4 {
		return nil, fmt.Errorf("entry batch has no count")
	}
	count := binary.BigEndian.Uint32(data[:4])
	offset := 4
	if uint64(count) > uint64((len(data)-4)/4) {
		return nil, fmt.Errorf("entry batch count exceeds payload")
	}
	entries := make([]*pb.Entry, 0, count)
	for i := uint32(0); i < count; i++ {
		if len(data)-offset < 4 {
			return nil, fmt.Errorf("entry batch has incomplete length")
		}
		size := binary.BigEndian.Uint32(data[offset : offset+4])
		offset += 4
		if uint64(size) > uint64(len(data)-offset) {
			return nil, fmt.Errorf("entry batch has incomplete entry")
		}
		var entry pb.Entry
		if err := proto.Unmarshal(data[offset:offset+int(size)], &entry); err != nil {
			return nil, err
		}
		entries = append(entries, &entry)
		offset += int(size)
	}
	if offset != len(data) || len(entries) == 0 {
		return nil, fmt.Errorf("invalid entry batch payload")
	}
	return entries, nil
}

func cloneEntries(entries []*pb.Entry) []*pb.Entry {
	out := make([]*pb.Entry, len(entries))
	for i, entry := range entries {
		out[i] = proto.Clone(entry).(*pb.Entry)
	}
	return out
}

func equalEntry(a, b *pb.Entry) bool {
	return a.GetIndex() == b.GetIndex() && a.GetTerm() == b.GetTerm() &&
		a.GetType() == b.GetType() && bytes.Equal(a.GetData(), b.GetData())
}

func writeAll(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := writer.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
