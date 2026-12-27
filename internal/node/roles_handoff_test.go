package node

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

func TestRoleMapAndConfChangeEncoding(t *testing.T) {
	initial := map[uint64]raft.ReplicaRole{
		1: raft.ReplicaRoleSER,
		2: raft.ReplicaRoleLOR,
	}
	rm := NewRoleMap(initial)
	// Mutating initial map must not affect RoleMap.
	initial[3] = raft.ReplicaRoleSER

	role, ok := rm.Role(1)
	require.True(t, ok)
	require.Equal(t, raft.ReplicaRoleSER, role)

	role, ok = rm.Role(2)
	require.True(t, ok)
	require.Equal(t, raft.ReplicaRoleLOR, role)

	_, ok = rm.Role(3)
	require.False(t, ok)

	// NewAddVoterConfChange must always add a normal voter, never a learner.
	cc, err := NewAddVoterConfChange(3, raft.ReplicaRoleLOR)
	require.NoError(t, err)
	require.Equal(t, pb.ConfChangeAddNode, cc.GetType())
	require.Equal(t, uint64(3), cc.GetNodeId())

	decoded, ok, err := DecodeConfChangeRole(cc.GetContext())
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, raft.ReplicaRoleLOR, decoded)

	require.NoError(t, ApplyConfChangeToRoles(rm, cc))
	role, ok = rm.Role(3)
	require.True(t, ok)
	require.Equal(t, raft.ReplicaRoleLOR, role)

	// ConfChangeV2 single voter addition carries role in Context.
	serCtx, err := EncodeConfChangeRole(raft.ReplicaRoleSER)
	require.NoError(t, err)
	ccv2 := &pb.ConfChangeV2{
		Changes: []*pb.ConfChangeSingle{{
			Type:   pb.ConfChangeAddNode.Enum(),
			NodeId: new(uint64(4)),
		}},
		Context: serCtx,
	}
	require.NoError(t, ApplyConfChangeV2ToRoles(rm, ccv2))
	role, ok = rm.Role(4)
	require.True(t, ok)
	require.Equal(t, raft.ReplicaRoleSER, role)

	// Learners are ignored so an LOR can never be tracked as a learner.
	learnerCC := &pb.ConfChange{
		Type:    pb.ConfChangeAddLearnerNode.Enum(),
		NodeId:  new(uint64(5)),
		Context: cc.GetContext(),
	}
	require.NoError(t, ApplyConfChangeToRoles(rm, learnerCC))
	_, ok = rm.Role(5)
	require.False(t, ok)

	// Remove deletes from RoleMap.
	require.NoError(t, ApplyConfChangeToRoles(rm, NewRemoveVoterConfChange(2)))
	_, ok = rm.Role(2)
	require.False(t, ok)

	snap := rm.Snapshot()
	require.Equal(t, map[uint64]raft.ReplicaRole{
		1: raft.ReplicaRoleSER,
		3: raft.ReplicaRoleLOR,
		4: raft.ReplicaRoleSER,
	}, snap)
}

func TestDecodeConfChangeRoleEdgeCases(t *testing.T) {
	_, ok, err := DecodeConfChangeRole(nil)
	require.NoError(t, err)
	require.False(t, ok)

	_, _, err = DecodeConfChangeRole([]byte(`{"role":"learner"}`))
	require.ErrorIs(t, err, ErrInvalidRole)

	_, _, err = DecodeConfChangeRole([]byte(`{bad-json`))
	require.Error(t, err)

	_, err = NewAddVoterConfChange(0, raft.ReplicaRoleSER)
	require.Error(t, err)
}

func TestSelectSERLeaderCandidate(t *testing.T) {
	roles := NewRoleMap(map[uint64]raft.ReplicaRole{
		1: raft.ReplicaRoleLOR,
		2: raft.ReplicaRoleLOR,
		3: raft.ReplicaRoleSER,
		4: raft.ReplicaRoleSER,
		5: raft.ReplicaRoleSER,
	})

	// Not leader -> no candidate.
	_, ok := SelectSERLeaderCandidate(raft.Status{
		BasicStatus: raft.BasicStatus{
			ID:        1,
			SoftState: raft.SoftState{RaftState: raft.StateFollower},
		},
		Progress: map[uint64]tracker.Progress{
			3: {Match: 10},
		},
	}, roles)
	require.False(t, ok)

	// Picks highest Match SER, ignores LOR (even with higher Match) and learners.
	target, ok := SelectSERLeaderCandidate(raft.Status{
		BasicStatus: raft.BasicStatus{
			ID:        1,
			SoftState: raft.SoftState{RaftState: raft.StateLeader},
		},
		Progress: map[uint64]tracker.Progress{
			1: {Match: 100},
			2: {Match: 99},
			3: {Match: 40},
			4: {Match: 50},
			5: {Match: 80, IsLearner: true},
		},
	}, roles)
	require.True(t, ok)
	require.Equal(t, uint64(4), target)

	// Tie-break by lowest node ID.
	target, ok = SelectSERLeaderCandidate(raft.Status{
		BasicStatus: raft.BasicStatus{
			ID:        1,
			SoftState: raft.SoftState{RaftState: raft.StateLeader},
		},
		Progress: map[uint64]tracker.Progress{
			1: {Match: 50},
			4: {Match: 50},
			3: {Match: 50},
		},
	}, roles)
	require.True(t, ok)
	require.Equal(t, uint64(3), target)

	// Only LOR peers -> no SER candidate.
	_, ok = SelectSERLeaderCandidate(raft.Status{
		BasicStatus: raft.BasicStatus{
			ID:        1,
			SoftState: raft.SoftState{RaftState: raft.StateLeader},
		},
		Progress: map[uint64]tracker.Progress{
			1: {Match: 10},
			2: {Match: 10},
		},
	}, roles)
	require.False(t, ok)
}

func TestLORLeaderTransfersLeadershipToSER(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	roles := map[uint64]raft.ReplicaRole{
		1: raft.ReplicaRoleLOR,
		2: raft.ReplicaRoleSER,
		3: raft.ReplicaRoleSER,
	}
	peers := []raft.Peer{{ID: 1}, {ID: 2}, {ID: 3}}

	bus := &inMemBus{drivers: make(map[uint64]*Driver)}
	drivers := make(map[uint64]*Driver)
	rawNodes := make(map[uint64]raft.Node)
	appliers := make(map[uint64]*handoffTestApplier)

	for _, id := range []uint64{1, 2, 3} {
		memStore := raft.NewMemoryStorage()
		rn := raft.StartNode(&raft.Config{
			ID:              id,
			ElectionTick:    10,
			HeartbeatTick:   1,
			Storage:         memStore,
			MaxSizePerMsg:   ^uint64(0),
			MaxInflightMsgs: 256,
			ReplicaRole:     roles[id],
		}, peers)
		rawNodes[id] = rn

		var applier Applier
		if roles[id] == raft.ReplicaRoleSER {
			a := &handoffTestApplier{}
			appliers[id] = a
			applier = a
		}
		d := New(Options{
			Node:      rn,
			Role:      roles[id],
			Roles:     NewRoleMap(roles),
			Log:       &raftMemStoreLog{store: memStore},
			Transport: &inMemBusTransport{bus: bus, ctx: ctx},
			Applier:   applier,
		})
		drivers[id] = d
		bus.register(id, d)
		go func(drv *Driver) { _ = drv.Run() }(d)
	}
	defer func() {
		for _, d := range drivers {
			d.Stop()
		}
	}()

	// Wait for bootstrap ConfChange entries (indices 1..3) to be applied so
	// Raft does not ignore Campaign with pending config changes.
	require.Eventually(t, func() bool {
		return drivers[1].RaftProcessedIndex() >= 3 &&
			drivers[2].RaftProcessedIndex() >= 3 &&
			drivers[3].RaftProcessedIndex() >= 3
	}, 5*time.Second, 5*time.Millisecond, "bootstrap conf changes should apply")

	// Drive heartbeats/ticks after node 1 triggers Campaign so LOR (node 1) wins.
	require.NoError(t, rawNodes[1].Campaign(ctx))

	tickDone := make(chan struct{})
	go func() {
		defer close(tickDone)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				for _, d := range drivers {
					_ = d.Tick(ctx)
				}
			}
		}
	}()
	defer func() {
		cancel()
		<-tickDone
	}()

	require.Eventually(t, func() bool {
		return drivers[1].Status().RaftState == raft.StateLeader
	}, 5*time.Second, 10*time.Millisecond, "LOR node 1 should win election")

	// LOR leader must reject normal writes locally.
	require.ErrorIs(t, drivers[1].Propose(ctx, []byte("blocked")), ErrLORCannotAcceptWrites)

	transferred := make(chan uint64, 1)
	handoff := NewLORHandoff(LORHandoffOptions{
		Driver:        drivers[1],
		Roles:         NewRoleMap(roles),
		RetryInterval: 20 * time.Millisecond,
		OnTransfer: func(_, to uint64) {
			select {
			case transferred <- to:
			default:
			}
		},
	})
	go func() { _ = handoff.Run(ctx) }()

	// Wait for leadership to move to one of the SERs (node 2 or 3).
	var serLeader uint64
	require.Eventually(t, func() bool {
		for _, id := range []uint64{2, 3} {
			if drivers[id].Status().RaftState == raft.StateLeader {
				serLeader = id
				return true
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond, "leadership must transfer from LOR to a SER")

	select {
	case to := <-transferred:
		require.Contains(t, []uint64{2, 3}, to)
	case <-time.After(time.Second):
		t.Fatal("expected OnTransfer callback to fire")
	}

	// New SER leader must accept and commit a normal write; SERs apply it, LOR skips it.
	require.NoError(t, drivers[serLeader].Propose(ctx, []byte("after-handoff")))
	require.Eventually(t, func() bool {
		return appliers[2].has([]byte("after-handoff")) && appliers[3].has([]byte("after-handoff"))
	}, 5*time.Second, 10*time.Millisecond, "SERs must apply committed entry after handoff")
	require.Equal(t, uint64(0), drivers[1].StateAppliedIndex())
}

type raftMemStoreLog struct {
	mu    sync.Mutex
	store *raft.MemoryStorage
}

func (l *raftMemStoreLog) SetHardState(st *pb.HardState) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.store.SetHardState(st)
}

func (l *raftMemStoreLog) Append(entries []*pb.Entry) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.store.Append(entries)
}

func (l *raftMemStoreLog) Sync() error { return nil }

type inMemBus struct {
	mu      sync.RWMutex
	drivers map[uint64]*Driver
}

func (b *inMemBus) register(id uint64, d *Driver) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.drivers[id] = d
}

type inMemBusTransport struct {
	bus *inMemBus
	ctx context.Context
}

func (t *inMemBusTransport) Send(msgs []*pb.Message) error {
	for _, msg := range msgs {
		t.bus.mu.RLock()
		target := t.bus.drivers[msg.GetTo()]
		t.bus.mu.RUnlock()
		if target == nil {
			continue
		}
		go func(d *Driver, m *pb.Message) {
			_ = d.Step(t.ctx, m)
		}(target, msg)
	}
	return nil
}

type handoffTestApplier struct {
	mu      sync.Mutex
	entries [][]byte
}

func (a *handoffTestApplier) Apply(entries []*pb.Entry) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, e := range entries {
		a.entries = append(a.entries, append([]byte(nil), e.GetData()...))
	}
	return nil
}

func (a *handoffTestApplier) has(want []byte) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, got := range a.entries {
		if string(got) == string(want) {
			return true
		}
	}
	return false
}
