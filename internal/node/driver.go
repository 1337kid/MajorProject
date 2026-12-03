// Package node drives one etcd Raft node through the Ready/Advance loop.
//
// Snapshot installation is deferred. A Ready that contains a snapshot returns
// ErrSnapshotUnsupported and is not advanced. AsyncStorageWrites must stay
// disabled: the driver calls Advance only after it has finished the current Ready.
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

// raftNode is the subset of raft.Node this driver uses.
type raftNode interface {
	Ready() <-chan raft.Ready
	Advance()
	Tick()
	Step(context.Context, *pb.Message) error
	Propose(context.Context, []byte) error
	ProposeConfChange(context.Context, pb.ConfChangeI) error
	ApplyConfChange(pb.ConfChangeI) *pb.ConfState
	Stop()
}

// Options configures a Driver. Role is kept here; it is not read back from
// the Raft status API.
type Options struct {
	Node      raftNode
	Role      raft.ReplicaRole
	Log       DurableLog
	Transport Transport
	Applier   Applier
}

// Driver is the Ready/Advance loop for one local replica.
type Driver struct {
	node      raftNode
	role      raft.ReplicaRole
	log       DurableLog
	transport Transport
	applier   Applier

	raftProcessed uint64
	stateApplied  uint64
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
	return &Driver{
		node:      opt.Node,
		role:      opt.Role,
		log:       opt.Log,
		transport: opt.Transport,
		applier:   opt.Applier,
		stepc:     make(chan stepReq),
		tickc:     make(chan chan struct{}),
		stopc:     make(chan struct{}),
	}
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
		return ErrSnapshotUnsupported
	}
	if len(rd.Messages) > 0 {
		if err := d.transport.Send(rd.Messages); err != nil {
			return err
		}
	}
	if err := d.walk(rd.CommittedEntries); err != nil {
		return err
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
			d.node.ApplyConfChange(&cc)
		case pb.EntryConfChangeV2:
			var cc pb.ConfChangeV2
			if err := proto.Unmarshal(e.GetData(), &cc); err != nil {
				return err
			}
			d.node.ApplyConfChange(&cc)
		default:
			if d.role == raft.ReplicaRoleSER {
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
		d.mu.Lock()
		if e.GetIndex() > d.raftProcessed {
			d.raftProcessed = e.GetIndex()
		}
		d.mu.Unlock()
	}
	return nil
}
