// Package node drives one etcd Raft node through the Ready/Advance loop.
//
// AsyncStorageWrites must stay disabled: the driver calls Advance only after
// it has finished the current Ready.
package node

import (
	"context"
	"errors"
	"sync"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// ErrLORCannotAcceptWrites is returned by Driver.Propose when the local role
// is a LOR. The driver returns it itself and does not depend on raft.Step.
var ErrLORCannotAcceptWrites = errors.New("lor cannot accept writes")

// ErrSnapshotUnsupported is returned when a Ready contains a snapshot.
// The Ready is left unadvanced.
var ErrSnapshotUnsupported = errors.New("snapshot handling is not supported")

// ErrStopped is returned when the driver has been stopped.
var ErrStopped = errors.New("driver stopped")

// DurableLog persists HardState and log entries for one replica.
// Append must replace a conflicting uncommitted suffix.
type DurableLog interface {
	SetHardState(st *pb.HardState) error
	Append(entries []*pb.Entry) error
	Sync() error
}

// Transport delivers outbound Raft messages after they have been persisted.
type Transport interface {
	Send(msgs []*pb.Message) error
}

// Applier receives committed normal entries on a SER.
type Applier interface {
	Apply(entries []*pb.Entry) error
}

// AppliedIndexAdvancer advances durable state-machine metadata for entries,
// such as committed configuration changes, that do not mutate key-value data.
type AppliedIndexAdvancer interface {
	AdvanceAppliedIndex(index uint64) error
}

// SnapshotInstaller applies a persisted snapshot to the local state machine.
// SnapshotStorage, when implemented by the DurableLog, persists the snapshot
// before this installer reconstructs the state machine.
type SnapshotInstaller interface {
	Install(snapshot *pb.Snapshot) error
}

// SnapshotStorage persists a snapshot and coordinates it with the consensus log.
type SnapshotStorage interface {
	ApplySnapshot(snapshot *pb.Snapshot) error
}

// ReadStateHandler receives ReadIndex confirmations from Raft.
type ReadStateHandler interface {
	HandleReadStates(states []raft.ReadState)
}

// LifecycleObserver receives volatile Raft state changes for logging or status.
type LifecycleObserver interface {
	ObserveSoftState(state *raft.SoftState)
	ObserveStatus(status raft.Status)
}

// raftNode is the subset of raft.Node this driver uses.
type raftNode interface {
	Ready() <-chan raft.Ready
	Advance()
	Tick()
	Step(context.Context, *pb.Message) error
	Propose(context.Context, []byte) error
	ProposeConfChange(context.Context, pb.ConfChangeI) error
	ApplyConfChange(pb.ConfChangeI) *pb.ConfState
	TransferLeadership(context.Context, uint64, uint64)
	ForgetLeader(context.Context) error
	ReadIndex(context.Context, []byte) error
	Status() raft.Status
	ReportUnreachable(uint64)
	ReportSnapshot(uint64, raft.SnapshotStatus)
	Stop()
}

// Options configures a Driver. Role is kept here; it is not read back from
// the Raft status API.
type Options struct {
	Node                      raftNode
	Role                      raft.ReplicaRole
	Roles                     *RoleMap
	Log                       DurableLog
	Transport                 Transport
	Applier                   Applier
	Snapshots                 SnapshotInstaller
	ReadStates                ReadStateHandler
	Observer                  LifecycleObserver
	InitialRaftProcessedIndex uint64
	InitialAppliedIndex       uint64
}

// Driver is the Ready/Advance loop for one local replica.
type Driver struct {
	node       raftNode
	role       raft.ReplicaRole
	roles      *RoleMap
	log        DurableLog
	transport  Transport
	applier    Applier
	snapshots  SnapshotInstaller
	readStates ReadStateHandler
	observer   LifecycleObserver

	raftProcessed uint64
	stateApplied  uint64
	snapshotIndex uint64
	confState     *pb.ConfState
	mu            sync.Mutex

	stepc chan stepReq
	tickc chan chan struct{}
	stopc chan struct{}
	once  sync.Once
}

type stepReq struct {
	ctx  context.Context
	msg  *pb.Message
	errc chan error
}

// New returns a driver that stores role locally. Call Run to process Ready values.
func New(opt Options) *Driver {
	if opt.Node == nil {
		panic("node: nil Raft node")
	}
	if opt.Log == nil {
		panic("node: nil durable log")
	}
	if opt.Transport == nil {
		panic("node: nil transport")
	}
	return &Driver{
		node:          opt.Node,
		role:          opt.Role,
		roles:         opt.Roles,
		log:           opt.Log,
		transport:     opt.Transport,
		applier:       opt.Applier,
		snapshots:     opt.Snapshots,
		readStates:    opt.ReadStates,
		observer:      opt.Observer,
		raftProcessed: opt.InitialRaftProcessedIndex,
		stateApplied:  opt.InitialAppliedIndex,
		stepc:         make(chan stepReq),
		tickc:         make(chan chan struct{}),
		stopc:         make(chan struct{}),
	}
}

// Role returns the local ALO-Consensus replica role for this node.
func (d *Driver) Role() raft.ReplicaRole {
	return d.role
}

// Status returns a snapshot of the local Raft state.
func (d *Driver) Status() raft.Status {
	return d.node.Status()
}

// TransferLeadership asks Raft to move leadership to transferee.
func (d *Driver) TransferLeadership(ctx context.Context, lead, transferee uint64) {
	d.node.TransferLeadership(ctx, lead, transferee)
}

// ForgetLeader makes this follower leaderless until it observes an election.
func (d *Driver) ForgetLeader(ctx context.Context) error {
	return d.node.ForgetLeader(ctx)
}

// ReadIndex starts a linearizable-read confirmation.
func (d *Driver) ReadIndex(ctx context.Context, requestContext []byte) error {
	return d.node.ReadIndex(ctx, requestContext)
}

// ReportUnreachable reports a peer transport failure to Raft.
func (d *Driver) ReportUnreachable(id uint64) {
	d.node.ReportUnreachable(id)
}

// ReportSnapshot reports snapshot transfer success or failure to Raft.
func (d *Driver) ReportSnapshot(id uint64, status raft.SnapshotStatus) {
	d.node.ReportSnapshot(id, status)
}

// SnapshotIndex is the highest installed snapshot index.
func (d *Driver) SnapshotIndex() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.snapshotIndex
}

// ConfState returns the latest configuration applied to this node.
func (d *Driver) ConfState() pb.ConfState {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.confState == nil {
		return pb.ConfState{}
	}
	return *proto.Clone(d.confState).(*pb.ConfState)
}

// RaftProcessedIndex is the highest committed index the driver has finished
// walking, including normal entries a LOR skipped.
func (d *Driver) RaftProcessedIndex() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.raftProcessed
}

// StateAppliedIndex is the highest index applied to the SER state machine.
// A LOR does not advance this for normal entries.
func (d *Driver) StateAppliedIndex() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.stateApplied
}

// Propose rejects normal writes when the local role is LOR.
// It does not call the Raft node in that case.
func (d *Driver) Propose(ctx context.Context, data []byte) error {
	if d.role == raft.ReplicaRoleLOR {
		return ErrLORCannotAcceptWrites
	}
	return d.node.Propose(ctx, data)
}

// ProposeConfChange is accepted from either role. Configuration changes are
// not normal client writes.
func (d *Driver) ProposeConfChange(ctx context.Context, cc pb.ConfChangeI) error {
	return d.node.ProposeConfChange(ctx, cc)
}

// Step forwards a peer message to the Raft node from the driver loop.
func (d *Driver) Step(ctx context.Context, m *pb.Message) error {
	errc := make(chan error, 1)
	select {
	case d.stepc <- stepReq{ctx: ctx, msg: m, errc: errc}:
	case <-ctx.Done():
		return ctx.Err()
	case <-d.stopc:
		return ErrStopped
	}
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-d.stopc:
		return ErrStopped
	}
}

// Tick forwards one logical tick to the Raft node from the driver loop.
func (d *Driver) Tick(ctx context.Context) error {
	ack := make(chan struct{})
	select {
	case d.tickc <- ack:
	case <-ctx.Done():
		return ctx.Err()
	case <-d.stopc:
		return ErrStopped
	}
	select {
	case <-ack:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-d.stopc:
		return ErrStopped
	}
}

// Stop asks Run to return. It is safe to call more than once.
func (d *Driver) Stop() {
	d.once.Do(func() { close(d.stopc) })
}

// Run processes one Ready at a time. It returns after Stop, or when handling
// a Ready fails. A failed Ready is not advanced.
func (d *Driver) Run() error {
	defer d.node.Stop()
	for {
		select {
		case <-d.stopc:
			return nil
		case rd, ok := <-d.node.Ready():
			if !ok {
				return nil
			}
			if err := d.process(rd); err != nil {
				return err
			}
		case req := <-d.stepc:
			req.errc <- d.node.Step(req.ctx, req.msg)
		case ack := <-d.tickc:
			d.node.Tick()
			close(ack)
		}
	}
}

// process handles a single Ready and calls Advance only after every required
// step has succeeded. It does not read another Ready.
func (d *Driver) process(rd raft.Ready) error {
	if err := d.persist(rd); err != nil {
		return err
	}
	if !raft.IsEmptySnap(rd.Snapshot) {
		if d.snapshots == nil {
			return ErrSnapshotUnsupported
		}
		if err := d.snapshots.Install(rd.Snapshot); err != nil {
			return err
		}
		d.mu.Lock()
		d.snapshotIndex = rd.Snapshot.GetMetadata().GetIndex()
		d.confState = proto.Clone(rd.Snapshot.GetMetadata().GetConfState()).(*pb.ConfState)
		d.mu.Unlock()
	}
	if len(rd.Messages) > 0 {
		if err := d.transport.Send(rd.Messages); err != nil {
			for _, msg := range rd.Messages {
				if msg.GetType() == pb.MsgSnap {
					d.node.ReportSnapshot(msg.GetTo(), raft.SnapshotFailure)
				}
			}
			return err
		}
		for _, msg := range rd.Messages {
			if msg.GetType() == pb.MsgSnap {
				d.node.ReportSnapshot(msg.GetTo(), raft.SnapshotFinish)
			}
		}
	}
	if err := d.walk(rd.CommittedEntries); err != nil {
		return err
	}
	if len(rd.ReadStates) > 0 && d.readStates != nil {
		d.readStates.HandleReadStates(rd.ReadStates)
	}
	if rd.SoftState != nil && d.observer != nil {
		d.observer.ObserveSoftState(rd.SoftState)
	}
	if d.observer != nil {
		d.observer.ObserveStatus(d.node.Status())
	}
	d.node.Advance()
	return nil
}

func (d *Driver) persist(rd raft.Ready) error {
	if !raft.IsEmptyHardState(rd.HardState) {
		if err := d.log.SetHardState(rd.HardState); err != nil {
			return err
		}
	}
	if len(rd.Entries) > 0 {
		if err := d.log.Append(rd.Entries); err != nil {
			return err
		}
	}
	if !raft.IsEmptySnap(rd.Snapshot) {
		if storage, ok := d.log.(SnapshotStorage); ok {
			if err := storage.ApplySnapshot(rd.Snapshot); err != nil {
				return err
			}
		}
	}
	if rd.MustSync {
		if err := d.log.Sync(); err != nil {
			return err
		}
	}
	return nil
}

func (d *Driver) walk(entries []*pb.Entry) error {
	for _, e := range entries {
		switch e.GetType() {
		case pb.EntryConfChange:
			var cc pb.ConfChange
			if err := proto.Unmarshal(e.GetData(), &cc); err != nil {
				return err
			}
			confState := d.node.ApplyConfChange(&cc)
			if d.roles != nil {
				if err := ApplyConfChangeToRoles(d.roles, &cc); err != nil {
					return err
				}
			}
			if err := d.advanceAppliedIndex(e.GetIndex()); err != nil {
				return err
			}
			d.mu.Lock()
			d.confState = proto.Clone(confState).(*pb.ConfState)
			d.mu.Unlock()
		case pb.EntryConfChangeV2:
			var cc pb.ConfChangeV2
			if err := proto.Unmarshal(e.GetData(), &cc); err != nil {
				return err
			}
			confState := d.node.ApplyConfChange(&cc)
			if d.roles != nil {
				if err := ApplyConfChangeV2ToRoles(d.roles, &cc); err != nil {
					return err
				}
			}
			if err := d.advanceAppliedIndex(e.GetIndex()); err != nil {
				return err
			}
			d.mu.Lock()
			d.confState = proto.Clone(confState).(*pb.ConfState)
			d.mu.Unlock()
		default:
			if d.role == raft.ReplicaRoleSER {
				if d.applier == nil {
					return errors.New("node: nil applier for SER")
				}
				if e.GetIndex() <= d.StateAppliedIndex() {
					break
				}
				if len(e.GetData()) == 0 {
					if err := d.advanceAppliedIndex(e.GetIndex()); err != nil {
						return err
					}
				} else {
					if err := d.applier.Apply([]*pb.Entry{e}); err != nil {
						return err
					}
					d.mu.Lock()
					if e.GetIndex() > d.stateApplied {
						d.stateApplied = e.GetIndex()
					}
					d.mu.Unlock()
				}
			}
		}
		d.mu.Lock()
		if e.GetIndex() > d.raftProcessed {
			d.raftProcessed = e.GetIndex()
		}
		d.mu.Unlock()
	}
	return nil
}

func (d *Driver) advanceAppliedIndex(index uint64) error {
	if d.role != raft.ReplicaRoleSER {
		return nil
	}
	if index <= d.StateAppliedIndex() {
		return nil
	}
	if d.applier == nil {
		return errors.New("node: nil applier for SER")
	}
	if advancer, ok := d.applier.(AppliedIndexAdvancer); ok {
		if err := advancer.AdvanceAppliedIndex(index); err != nil {
			return err
		}
	}
	d.mu.Lock()
	if index > d.stateApplied {
		d.stateApplied = index
	}
	d.mu.Unlock()
	return nil
}
