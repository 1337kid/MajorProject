package node

import (
	"fmt"
	"sync"

	pb "go.etcd.io/raft/v3/raftpb"
)

// memLog is an in-memory consensus log. Append replaces a conflicting
// uncommitted suffix instead of blindly extending the log.
type memLog struct {
	mu    sync.Mutex
	ents  []*pb.Entry
	state pb.HardState
	syncs int
}

func newMemLog() *memLog {
	return &memLog{
		ents: []*pb.Entry{{Index: new(uint64(0)), Term: new(uint64(0))}},
	}
}

func (l *memLog) SetHardState(st *pb.HardState) error {
	if st == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.state = *st
	return nil
}

func (l *memLog) Sync() error {
	l.mu.Lock()
	l.syncs++
	l.mu.Unlock()
	return nil
}

func (l *memLog) Append(entries []*pb.Entry) error {
	if len(entries) == 0 {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	first := l.ents[0].GetIndex() + 1
	last := entries[0].GetIndex() + uint64(len(entries)) - 1
	if last < first {
		return nil
	}
	ents := entries
	if first > entries[0].GetIndex() {
		ents = entries[first-entries[0].GetIndex():]
	}
	offset := ents[0].GetIndex() - l.ents[0].GetIndex()
	switch {
	case uint64(len(l.ents)) > offset:
		prefix := append([]*pb.Entry{}, l.ents[:offset]...)
		l.ents = append(prefix, ents...)
	case uint64(len(l.ents)) == offset:
		l.ents = append(l.ents, ents...)
	default:
		return fmt.Errorf("missing log entry [last: %d, append at: %d]", l.ents[len(l.ents)-1].GetIndex(), ents[0].GetIndex())
	}
	return nil
}

func (l *memLog) entries() []*pb.Entry {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]*pb.Entry, len(l.ents)-1)
	copy(out, l.ents[1:])
	return out
}
