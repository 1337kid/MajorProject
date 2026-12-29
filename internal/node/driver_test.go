package node

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestMemLogReplacesConflictingSuffix(t *testing.T) {
	log := newMemLog()
	require.NoError(t, log.Append([]*pb.Entry{
		{Index: new(uint64(1)), Term: new(uint64(1)), Data: []byte("a")},
		{Index: new(uint64(2)), Term: new(uint64(1)), Data: []byte("b")},
		{Index: new(uint64(3)), Term: new(uint64(1)), Data: []byte("c")},
	}))
	require.NoError(t, log.Append([]*pb.Entry{
		{Index: new(uint64(2)), Term: new(uint64(2)), Data: []byte("b2")},
		{Index: new(uint64(3)), Term: new(uint64(2)), Data: []byte("d")},
	}))

	got := log.entries()
	require.Len(t, got, 3)
	require.Equal(t, []byte("a"), got[0].GetData())
	require.Equal(t, uint64(1), got[0].GetTerm())
	require.Equal(t, []byte("b2"), got[1].GetData())
	require.Equal(t, uint64(2), got[1].GetTerm())
	require.Equal(t, []byte("d"), got[2].GetData())
	require.Equal(t, uint64(3), got[2].GetIndex())
}

func TestLORProposeIsRejectedByDriver(t *testing.T) {
	events := newEventLog()
	log := &recordingLog{memLog: newMemLog(), events: events}
	node := newFakeNode(events)
	d := New(Options{
		Node:      node,
		Role:      raft.ReplicaRoleLOR,
		Log:       log,
		Transport: &recordingTransport{events: events},
		Applier:   &recordingApplier{events: events},
	})

	err := d.Propose(context.Background(), []byte("put"))

	require.ErrorIs(t, err, ErrLORCannotAcceptWrites)
	require.Empty(t, log.entries())
	require.NotContains(t, events.snapshot(), "node-propose")
}

func TestPersistAndSyncBeforeSend(t *testing.T) {
	events := newEventLog()
	d := testDriver(t, events, raft.ReplicaRoleSER)
	rd := readyWith(t, "a", true)

	require.NoError(t, d.process(rd))

	require.Equal(t, []string{"hardstate", "entries", "sync", "send", "apply:a", "advance"}, events.snapshot())
}

func TestMustSyncFalseDoesNotSync(t *testing.T) {
	events := newEventLog()
	d := testDriver(t, events, raft.ReplicaRoleSER)
	rd := readyWith(t, "a", false)

	require.NoError(t, d.process(rd))

	require.Equal(t, []string{"hardstate", "entries", "send", "apply:a", "advance"}, events.snapshot())
}

func TestNextReadyWaitsForCurrent(t *testing.T) {
	events := newEventLog()
	log := &blockingLog{
		recordingLog: recordingLog{memLog: newMemLog(), events: events},
		entered:      make(chan struct{}),
		release:      make(chan struct{}),
	}
	node := newFakeNode(events)
	transport := &recordingTransport{events: events}
	applier := &recordingApplier{events: events}
	d := New(Options{
		Node:      node,
		Role:      raft.ReplicaRoleSER,
		Log:       log,
		Transport: transport,
		Applier:   applier,
	})
	errc := make(chan error, 1)
	go func() { errc <- d.Run() }()

	node.ready <- readyWith(t, "a", true)
	<-log.entered
	node.ready <- readyWith(t, "b", true)
	require.Equal(t, []string{"hardstate", "entries"}, events.snapshot())

	close(log.release)
	require.Eventually(t, func() bool {
		return count(events.snapshot(), "advance") == 2
	}, 2*time.Second, 5*time.Millisecond)

	got := events.snapshot()
	firstAdvance := indexOf(got, "advance")
	require.Less(t, firstAdvance, indexAfter(got, firstAdvance+1, "entries"))
	require.Equal(t, "apply:a", got[firstAdvance-1])

	d.Stop()
	require.NoError(t, <-errc)
}

func TestSERAppliesNormalEntriesInOrder(t *testing.T) {
	events := newEventLog()
	d := testDriver(t, events, raft.ReplicaRoleSER)

	require.NoError(t, d.process(interleavedReady(t)))

	require.Equal(t, []string{"apply:a", "conf", "apply:b", "advance"}, events.snapshot())
	require.Equal(t, uint64(3), d.RaftProcessedIndex())
	require.Equal(t, uint64(3), d.StateAppliedIndex())
}

func TestReplayRebuildsConfigurationWithoutReapplyingStoredEntries(t *testing.T) {
	events := newEventLog()
	node := newFakeNode(events)
	d := New(Options{
		Node:                      node,
		Role:                      raft.ReplicaRoleSER,
		Log:                       &recordingLog{memLog: newMemLog(), events: events},
		Transport:                 &recordingTransport{events: events},
		Applier:                   &recordingApplier{events: events},
		InitialAppliedIndex:       3,
		InitialRaftProcessedIndex: 0,
	})
	confChange, err := proto.Marshal(&pb.ConfChange{
		Type:   pb.ConfChangeAddNode.Enum(),
		NodeId: new(uint64(2)),
	})
	require.NoError(t, err)

	err = d.process(raft.Ready{CommittedEntries: []*pb.Entry{
		{Index: new(uint64(1)), Term: new(uint64(1)), Type: pb.EntryNormal.Enum(), Data: []byte("already-applied")},
		{Index: new(uint64(2)), Term: new(uint64(1)), Type: pb.EntryConfChange.Enum(), Data: confChange},
		{Index: new(uint64(3)), Term: new(uint64(1)), Type: pb.EntryNormal.Enum()},
		{Index: new(uint64(4)), Term: new(uint64(1)), Type: pb.EntryNormal.Enum(), Data: []byte("new-entry")},
	}})

	require.NoError(t, err)
	require.Equal(t, []string{"conf", "apply:new-entry", "advance"}, events.snapshot())
	require.Equal(t, uint64(4), d.RaftProcessedIndex())
	require.Equal(t, uint64(4), d.StateAppliedIndex())
}

func TestLORSkipsNormalEntriesAndStillProcesses(t *testing.T) {
	events := newEventLog()
	d := testDriver(t, events, raft.ReplicaRoleLOR)

	require.NoError(t, d.process(interleavedReady(t)))

	require.Equal(t, []string{"conf", "advance"}, events.snapshot())
	require.Equal(t, uint64(3), d.RaftProcessedIndex())
	require.Zero(t, d.StateAppliedIndex())
}

func TestSnapshotIsRejectedAndNotAdvanced(t *testing.T) {
	events := newEventLog()
	d := testDriver(t, events, raft.ReplicaRoleSER)
	rd := readyWith(t, "a", true)
	rd.Snapshot = &pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: new(uint64(4)), Term: new(uint64(1))}}

	err := d.process(rd)

	require.ErrorIs(t, err, ErrSnapshotUnsupported)
	require.Equal(t, []string{"hardstate", "entries", "sync"}, events.snapshot())
	require.Zero(t, d.RaftProcessedIndex())
	require.Zero(t, d.StateAppliedIndex())
}

func TestSnapshotIsInstalledAndPersisted(t *testing.T) {
	events := newEventLog()
	log := &snapshotRecordingLog{
		recordingLog: recordingLog{memLog: newMemLog(), events: events},
	}
	installer := &recordingSnapshotInstaller{events: events}
	node := newFakeNode(events)
	d := New(Options{
		Node:      node,
		Role:      raft.ReplicaRoleSER,
		Log:       log,
		Transport: &recordingTransport{events: events},
		Applier:   &recordingApplier{events: events},
		Snapshots: installer,
	})
	rd := readyWith(t, "a", true)
	rd.Snapshot = &pb.Snapshot{
		Metadata: &pb.SnapshotMetadata{
			Index:     new(uint64(4)),
			Term:      new(uint64(2)),
			ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}},
		},
	}

	require.NoError(t, d.process(rd))
	require.Equal(t, []string{"hardstate", "entries", "snapshot", "sync", "install-snapshot", "send", "apply:a", "advance"}, events.snapshot())
	require.Equal(t, uint64(4), d.SnapshotIndex())
	confState := d.ConfState()
	require.Equal(t, []uint64{1, 2, 3}, confState.GetVoters())
}

func TestReadStatesAndNOOPsAreHandled(t *testing.T) {
	events := newEventLog()
	readStates := &recordingReadStateHandler{events: events}
	node := newFakeNode(events)
	d := New(Options{
		Node:       node,
		Role:       raft.ReplicaRoleSER,
		Log:        &recordingLog{memLog: newMemLog(), events: events},
		Transport:  &recordingTransport{events: events},
		Applier:    &recordingApplier{events: events},
		ReadStates: readStates,
	})
	rd := raft.Ready{
		ReadStates: []raft.ReadState{{Index: 7, RequestCtx: []byte("read-1")}},
		CommittedEntries: []*pb.Entry{
			{Index: new(uint64(1)), Term: new(uint64(1)), Type: pb.EntryNormal.Enum()},
			{Index: new(uint64(2)), Term: new(uint64(1)), Type: pb.EntryNormal.Enum(), Data: []byte("put")},
		},
	}

	require.NoError(t, d.process(rd))
	require.Equal(t, uint64(2), d.RaftProcessedIndex())
	require.Equal(t, uint64(2), d.StateAppliedIndex())
	require.Equal(t, []string{"apply:put", "read-state:7:read-1", "advance"}, events.snapshot())
}

func TestStepTickAndStop(t *testing.T) {
	events := newEventLog()
	node := newFakeNode(events)
	d := New(Options{
		Node:      node,
		Role:      raft.ReplicaRoleSER,
		Log:       &recordingLog{memLog: newMemLog(), events: events},
		Transport: &recordingTransport{events: events},
		Applier:   &recordingApplier{events: events},
	})
	errc := make(chan error, 1)
	go func() { errc <- d.Run() }()

	ctx := context.Background()
	require.NoError(t, d.Tick(ctx))
	require.NoError(t, d.Step(ctx, &pb.Message{From: new(uint64(2)), To: new(uint64(1)), Type: pb.MsgHeartbeat.Enum()}))
	require.Contains(t, events.snapshot(), "tick")
	require.Contains(t, events.snapshot(), "step")

	d.Stop()
	require.NoError(t, <-errc)
	require.Contains(t, events.snapshot(), "node-stop")
}

func TestSERDriverAppliesCommittedProposal(t *testing.T) {
	ms := raft.NewMemoryStorage()
	log := &storageLog{memLog: newMemLog(), ms: ms}
	applier := &recordingApplier{events: newEventLog()}
	raw := raft.StartNode(&raft.Config{
		ID:              1,
		ElectionTick:    10,
		HeartbeatTick:   1,
		Storage:         ms,
		MaxSizePerMsg:   ^uint64(0),
		MaxInflightMsgs: 256,
		ReplicaRole:     raft.ReplicaRoleSER,
	}, []raft.Peer{{ID: 1}})
	d := New(Options{
		Node:      raw,
		Role:      raft.ReplicaRoleSER,
		Log:       log,
		Transport: &recordingTransport{events: newEventLog()},
		Applier:   applier,
	})
	errc := make(chan error, 1)
	go func() { errc <- d.Run() }()
	defer func() {
		d.Stop()
		<-errc
	}()

	ctx := context.Background()
	require.Eventually(t, func() bool {
		return d.RaftProcessedIndex() >= 1
	}, 2*time.Second, 5*time.Millisecond)
	for i := 0; i < 40; i++ {
		require.NoError(t, d.Tick(ctx))
	}
	require.NoError(t, d.Propose(ctx, []byte("hello")))
	require.Eventually(t, func() bool {
		return containsData(applier.applied(), []byte("hello"))
	}, 2*time.Second, 10*time.Millisecond)
	require.Greater(t, d.StateAppliedIndex(), uint64(0))
}

type eventLog struct {
	mu sync.Mutex
	ev []string
}

func newEventLog() *eventLog { return &eventLog{} }

func (e *eventLog) add(s string) {
	e.mu.Lock()
	e.ev = append(e.ev, s)
	e.mu.Unlock()
}

func (e *eventLog) snapshot() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]string, len(e.ev))
	copy(out, e.ev)
	return out
}

type recordingLog struct {
	*memLog
	events *eventLog
}

func (l *recordingLog) SetHardState(st *pb.HardState) error {
	l.events.add("hardstate")
	return l.memLog.SetHardState(st)
}

func (l *recordingLog) Append(entries []*pb.Entry) error {
	l.events.add("entries")
	return l.memLog.Append(entries)
}

func (l *recordingLog) Sync() error {
	l.events.add("sync")
	return l.memLog.Sync()
}

type snapshotRecordingLog struct {
	recordingLog
}

func (l *snapshotRecordingLog) ApplySnapshot(*pb.Snapshot) error {
	l.events.add("snapshot")
	return nil
}

type recordingSnapshotInstaller struct {
	events *eventLog
}

func (i *recordingSnapshotInstaller) Install(*pb.Snapshot) error {
	i.events.add("install-snapshot")
	return nil
}

type recordingReadStateHandler struct {
	events *eventLog
}

func (h *recordingReadStateHandler) HandleReadStates(states []raft.ReadState) {
	for _, state := range states {
		h.events.add("read-state:" + fmt.Sprint(state.Index) + ":" + string(state.RequestCtx))
	}
}

type blockingLog struct {
	recordingLog
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (l *blockingLog) Append(entries []*pb.Entry) error {
	l.events.add("entries")
	l.once.Do(func() {
		close(l.entered)
		<-l.release
	})
	return l.memLog.Append(entries)
}

type recordingTransport struct {
	events *eventLog
}

func (t *recordingTransport) Send(msgs []*pb.Message) error {
	t.events.add("send")
	return nil
}

type recordingApplier struct {
	events *eventLog
	mu     sync.Mutex
	data   [][]byte
}

func (a *recordingApplier) Apply(entries []*pb.Entry) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, e := range entries {
		a.events.add("apply:" + string(e.GetData()))
		a.data = append(a.data, append([]byte(nil), e.GetData()...))
	}
	return nil
}

func (a *recordingApplier) applied() [][]byte {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([][]byte, len(a.data))
	copy(out, a.data)
	return out
}

type storageLog struct {
	*memLog
	ms *raft.MemoryStorage
}

func (l *storageLog) SetHardState(st *pb.HardState) error {
	if err := l.memLog.SetHardState(st); err != nil {
		return err
	}
	return l.ms.SetHardState(st)
}

func (l *storageLog) Append(entries []*pb.Entry) error {
	if err := l.memLog.Append(entries); err != nil {
		return err
	}
	return l.ms.Append(entries)
}

type fakeNode struct {
	ready  chan raft.Ready
	events *eventLog
}

func newFakeNode(events *eventLog) *fakeNode {
	return &fakeNode{ready: make(chan raft.Ready, 4), events: events}
}

func (f *fakeNode) Ready() <-chan raft.Ready { return f.ready }

func (f *fakeNode) Advance() { f.events.add("advance") }

func (f *fakeNode) Tick() { f.events.add("tick") }

func (f *fakeNode) Step(context.Context, *pb.Message) error {
	f.events.add("step")
	return nil
}

func (f *fakeNode) Propose(context.Context, []byte) error {
	f.events.add("node-propose")
	return nil
}

func (f *fakeNode) ProposeConfChange(context.Context, pb.ConfChangeI) error {
	f.events.add("node-conf")
	return nil
}

func (f *fakeNode) ApplyConfChange(pb.ConfChangeI) *pb.ConfState {
	f.events.add("conf")
	return &pb.ConfState{}
}

func (f *fakeNode) TransferLeadership(context.Context, uint64, uint64) {}

func (f *fakeNode) ForgetLeader(context.Context) error { return nil }

func (f *fakeNode) ReadIndex(context.Context, []byte) error { return nil }

func (f *fakeNode) Status() raft.Status { return raft.Status{} }

func (f *fakeNode) ReportUnreachable(uint64) {}

func (f *fakeNode) ReportSnapshot(uint64, raft.SnapshotStatus) {}

func (f *fakeNode) Stop() { f.events.add("node-stop") }

func testDriver(t *testing.T, events *eventLog, role raft.ReplicaRole) *Driver {
	t.Helper()
	return New(Options{
		Node:      newFakeNode(events),
		Role:      role,
		Log:       &recordingLog{memLog: newMemLog(), events: events},
		Transport: &recordingTransport{events: events},
		Applier:   &recordingApplier{events: events},
	})
}

func readyWith(t *testing.T, data string, mustSync bool) raft.Ready {
	t.Helper()
	entry := &pb.Entry{Index: new(uint64(1)), Term: new(uint64(1)), Data: []byte(data)}
	rd := raft.Ready{
		Entries:          []*pb.Entry{entry},
		CommittedEntries: []*pb.Entry{entry},
		Messages:         []*pb.Message{{To: new(uint64(2)), Type: pb.MsgApp.Enum()}},
		MustSync:         mustSync,
	}
	rd.HardState = &pb.HardState{Term: new(uint64(1)), Vote: new(uint64(1)), Commit: new(uint64(1))}
	return rd
}

func interleavedReady(t *testing.T) raft.Ready {
	t.Helper()
	cc := &pb.ConfChange{Type: pb.ConfChangeAddNode.Enum(), NodeId: new(uint64(2))}
	data, err := proto.Marshal(cc)
	require.NoError(t, err)
	return raft.Ready{
		CommittedEntries: []*pb.Entry{
			{Index: new(uint64(1)), Term: new(uint64(1)), Data: []byte("a")},
			{Index: new(uint64(2)), Term: new(uint64(1)), Type: pb.EntryConfChange.Enum(), Data: data},
			{Index: new(uint64(3)), Term: new(uint64(1)), Data: []byte("b")},
		},
	}
}

func count(events []string, want string) int {
	n := 0
	for _, e := range events {
		if e == want {
			n++
		}
	}
	return n
}

func indexOf(events []string, want string) int {
	for i, e := range events {
		if e == want {
			return i
		}
	}
	return -1
}

func indexAfter(events []string, start int, want string) int {
	for i := start; i < len(events); i++ {
		if events[i] == want {
			return i
		}
	}
	return -1
}

func containsData(applied [][]byte, want []byte) bool {
	for _, d := range applied {
		if string(d) == string(want) {
			return true
		}
	}
	return false
}
