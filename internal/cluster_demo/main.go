package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"sync"
	"time"

	"github.com/1337kid/MajorProject/internal/node"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

const (
	serCount  = 3
	lorCount  = 2
	nodeCount = serCount + lorCount
)

type clusterLog struct {
	mu      sync.Mutex
	storage *raft.MemoryStorage
}

func (l *clusterLog) SetHardState(state *pb.HardState) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.storage.SetHardState(state)
}

func (l *clusterLog) Append(entries []*pb.Entry) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.storage.Append(entries)
}

func (l *clusterLog) Sync() error {
	return nil
}

func (l *clusterLog) ApplySnapshot(snapshot *pb.Snapshot) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.storage.ApplySnapshot(snapshot)
}

type clusterTransport struct {
	mu       sync.RWMutex
	drivers  map[uint64]*node.Driver
	roles    map[uint64]raft.ReplicaRole
	messages chan *pb.Message
}

func newClusterTransport() *clusterTransport {
	return &clusterTransport{
		drivers:  make(map[uint64]*node.Driver),
		roles:    make(map[uint64]raft.ReplicaRole),
		messages: make(chan *pb.Message, 256),
	}
}

func (t *clusterTransport) register(id uint64, role raft.ReplicaRole, driver *node.Driver) {
	t.mu.Lock()
	t.drivers[id] = driver
	t.roles[id] = role
	t.mu.Unlock()
}

func (t *clusterTransport) Send(messages []*pb.Message) error {
	for _, message := range messages {
		t.messages <- message
	}
	return nil
}

func (t *clusterTransport) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case message := <-t.messages:
			t.deliver(ctx, message)
		}
	}
}

func (t *clusterTransport) deliver(ctx context.Context, message *pb.Message) {
	t.mu.RLock()
	target := t.drivers[message.GetTo()]
	fromRole := t.roles[message.GetFrom()]
	toRole := t.roles[message.GetTo()]
	t.mu.RUnlock()
	if target == nil {
		fmt.Printf("[network] dropping message for unknown node %d\n", message.GetTo())
		return
	}

	if name := messageName(message); name != "" {
		fmt.Printf("[network] %s node %d -> %s node %d: %s\n",
			roleName(fromRole), message.GetFrom(),
			roleName(toRole), message.GetTo(), name)
	}
	if err := target.Step(ctx, message); err != nil && !errors.Is(err, node.ErrStopped) && !errors.Is(err, context.Canceled) {
		fmt.Printf("[network] delivery failed: %v\n", err)
	}
}

type clusterApplier struct {
	id   uint64
	mu   sync.Mutex
	data [][]byte
}

func (a *clusterApplier) Apply(entries []*pb.Entry) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, entry := range entries {
		a.data = append(a.data, append([]byte(nil), entry.GetData()...))
		fmt.Printf("[state machine] SER %d applied committed entry at index %d: %q\n",
			a.id, entry.GetIndex(), string(entry.GetData()))
	}
	return nil
}

func (a *clusterApplier) hasData(want string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, data := range a.data {
		if string(data) == want {
			return true
		}
	}
	return false
}

type clusterReadStates struct {
	id        uint64
	confirmed chan<- raft.ReadState
}

func (h *clusterReadStates) HandleReadStates(states []raft.ReadState) {
	for _, state := range states {
		fmt.Printf("[read-index] SER %d confirmed leadership through index %d for request %q\n",
			h.id, state.Index, string(state.RequestCtx))
		select {
		case h.confirmed <- state:
		default:
		}
	}
}

type clusterObserver struct {
	id   uint64
	role raft.ReplicaRole
	mu   sync.Mutex
	term uint64
}

func (o *clusterObserver) ObserveSoftState(state *raft.SoftState) {
	if state.RaftState == raft.StateLeader {
		fmt.Printf("[election] %s node %d won leadership; Raft majority quorum reached (%d of %d votes required)\n",
			roleName(o.role), o.id, nodeCount/2+1, nodeCount)
	} else if state.Lead != 0 {
		fmt.Printf("[election] %s node %d recognizes node %d as leader\n",
			roleName(o.role), o.id, state.Lead)
	}
}

func (o *clusterObserver) ObserveStatus(status raft.Status) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if status.GetTerm() != o.term {
		o.term = status.GetTerm()
		fmt.Printf("[consensus] %s node %d entered term %d\n",
			roleName(o.role), o.id, o.term)
	}
}

func main() {
	fmt.Println("=== Five-node ALO-Consensus lifecycle demo ===")
	raft.SetLogger(&raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)})
	fmt.Printf("[setup] %d voters total: %d SER + %d LOR; Raft quorum is %d votes\n",
		nodeCount, serCount, lorCount, nodeCount/2+1)
	fmt.Println("[setup] SERs apply committed entries; LORs vote and retain the log but never apply database entries.")
	fmt.Println("[setup] Memory-only demo: messages and log entries are not durably stored; transport is not TCP.")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := newClusterTransport()
	go transport.run(ctx)

	peers := make([]raft.Peer, 0, nodeCount)
	for id := uint64(1); id <= nodeCount; id++ {
		peers = append(peers, raft.Peer{ID: id})
	}

	drivers := make(map[uint64]*node.Driver, nodeCount)
	roles := make(map[uint64]raft.ReplicaRole, nodeCount)
	appliers := make(map[uint64]*clusterApplier, serCount)
	runErrors := make(chan error, nodeCount)
	readConfirmed := make(chan raft.ReadState, 1)

	for id := uint64(1); id <= nodeCount; id++ {
		role := raft.ReplicaRoleSER
		if id > serCount {
			role = raft.ReplicaRoleLOR
		}
		roles[id] = role

		storage := raft.NewMemoryStorage()
		rawNode := raft.StartNode(&raft.Config{
			ID:              id,
			ElectionTick:    10,
			HeartbeatTick:   1,
			Storage:         storage,
			MaxSizePerMsg:   ^uint64(0),
			MaxInflightMsgs: 256,
			ReplicaRole:     role,
		}, peers)

		var applier *clusterApplier
		if role == raft.ReplicaRoleSER {
			applier = &clusterApplier{id: id}
			appliers[id] = applier
		}
		driver := node.New(node.Options{
			Node:       rawNode,
			Role:       role,
			Log:        &clusterLog{storage: storage},
			Transport:  transport,
			Applier:    applier,
			ReadStates: &clusterReadStates{id: id, confirmed: readConfirmed},
			Observer:   &clusterObserver{id: id, role: role},
		})
		drivers[id] = driver
		transport.register(id, role, driver)

		fmt.Printf("[setup] node %d configured as %s\n", id, roleName(role))
		go func(id uint64, driver *node.Driver) {
			if err := driver.Run(); err != nil && !errors.Is(err, raft.ErrStopped) {
				fmt.Printf("[node %d] driver stopped with error: %v\n", id, err)
			}
			runErrors <- nil
		}(id, driver)
	}

	leaderID := waitForLeader(ctx, drivers)
	if leaderID == 0 {
		fmt.Println("[cluster] no leader elected before timeout")
		stopCluster(drivers)
		cancel()
		waitForNodes(runErrors)
		return
	}

	if roles[leaderID] == raft.ReplicaRoleLOR {
		fmt.Printf("[leadership] LOR %d won the election but cannot serve writes; transferring leadership to a SER\n", leaderID)
		serLeader := uint64(0)
		for id := uint64(1); id <= serCount; id++ {
			serLeader = id
			break
		}
		drivers[leaderID].TransferLeadership(ctx, leaderID, serLeader)
		leaderID = waitForSERLeader(ctx, drivers, roles)
		if leaderID == 0 {
			fmt.Println("[cluster] leadership did not move to a SER; refusing to propose writes")
			stopCluster(drivers)
			cancel()
			waitForNodes(runErrors)
			return
		}
	}
	fmt.Printf("[cluster] %s node %d is the write-serving leader\n", roleName(roles[leaderID]), leaderID)

	command := "PUT key=hello value=world"
	fmt.Printf("[client] submitting %q to SER leader %d\n", command, leaderID)
	if err := drivers[leaderID].Propose(ctx, []byte(command)); err != nil {
		fmt.Printf("[client] proposal rejected: %v\n", err)
		stopCluster(drivers)
		cancel()
		waitForNodes(runErrors)
		return
	}

	if !waitForCommit(ctx, drivers, appliers, roles, leaderID, command) {
		fmt.Println("[client] timed out waiting for the committed write to apply")
		stopCluster(drivers)
		cancel()
		waitForNodes(runErrors)
		return
	}

	fmt.Println("[client] requesting a linearizable-read confirmation (ReadIndex; no RocksDB GET in this demo)")
	if err := drivers[leaderID].ReadIndex(ctx, []byte("demo-read")); err != nil {
		fmt.Printf("[client] ReadIndex request failed: %v\n", err)
	} else {
		waitForReadConfirmation(ctx, drivers, readConfirmed, leaderID)
	}

	printFinalState(drivers, roles)
	stopCluster(drivers)
	cancel()
	waitForNodes(runErrors)
}

func waitForLeader(ctx context.Context, drivers map[uint64]*node.Driver) uint64 {
	fmt.Println("[election] ticking all five nodes until one wins an election")
	for attempt := 0; attempt < 300; attempt++ {
		tickAll(ctx, drivers)
		for id, driver := range drivers {
			if driver.Status().RaftState == raft.StateLeader {
				return id
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return 0
}

func waitForSERLeader(ctx context.Context, drivers map[uint64]*node.Driver, roles map[uint64]raft.ReplicaRole) uint64 {
	for attempt := 0; attempt < 300; attempt++ {
		tickAll(ctx, drivers)
		for id, driver := range drivers {
			if roles[id] == raft.ReplicaRoleSER && driver.Status().RaftState == raft.StateLeader {
				return id
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return 0
}

func waitForCommit(ctx context.Context, drivers map[uint64]*node.Driver, appliers map[uint64]*clusterApplier, roles map[uint64]raft.ReplicaRole, leaderID uint64, command string) bool {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		tickAll(ctx, drivers)
		leaderIndex := drivers[leaderID].StateAppliedIndex()
		serApplied := true
		for id, applier := range appliers {
			if !applier.hasData(command) || drivers[id].StateAppliedIndex() < leaderIndex {
				serApplied = false
				break
			}
		}
		lorProcessed := true
		for id, role := range roles {
			if role == raft.ReplicaRoleLOR && drivers[id].RaftProcessedIndex() < leaderIndex {
				lorProcessed = false
			}
		}
		if leaderIndex > 0 && serApplied && lorProcessed {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

func waitForReadConfirmation(ctx context.Context, drivers map[uint64]*node.Driver, confirmed <-chan raft.ReadState, leaderID uint64) {
	for attempt := 0; attempt < 300; attempt++ {
		tickAll(ctx, drivers)
		select {
		case readState := <-confirmed:
			for drivers[leaderID].StateAppliedIndex() < readState.Index && attempt < 300 {
				tickAll(ctx, drivers)
				time.Sleep(10 * time.Millisecond)
			}
			if drivers[leaderID].StateAppliedIndex() >= readState.Index {
				fmt.Printf("[read-index] safe to read at leader %d: applied index %d >= read index %d\n",
					leaderID, drivers[leaderID].StateAppliedIndex(), readState.Index)
			}
			return
		default:
			time.Sleep(10 * time.Millisecond)
		}
	}
	fmt.Println("[read-index] timed out waiting for a ReadIndex confirmation")
}

func tickAll(ctx context.Context, drivers map[uint64]*node.Driver) {
	for id, driver := range drivers {
		if err := driver.Tick(ctx); err != nil && !errors.Is(err, node.ErrStopped) && !errors.Is(err, context.Canceled) {
			fmt.Printf("[node %d] tick failed: %v\n", id, err)
		}
	}
}

func printFinalState(drivers map[uint64]*node.Driver, roles map[uint64]raft.ReplicaRole) {
	fmt.Println("[cluster] final replica state:")
	for id := uint64(1); id <= nodeCount; id++ {
		driver := drivers[id]
		status := driver.Status()
		fmt.Printf("  node %d (%s): consensus-state=%s leader=%d committed-log-processed=%d state-machine-applied=%d\n",
			id, roleName(roles[id]), status.RaftState, status.Lead,
			driver.RaftProcessedIndex(), driver.StateAppliedIndex())
	}
	fmt.Println("[cluster] LORs should show committed-log progress but zero state-machine application.")
}

func roleName(role raft.ReplicaRole) string {
	if role == raft.ReplicaRoleLOR {
		return "LOR"
	}
	return "SER"
}

func messageName(message *pb.Message) string {
	switch message.GetType() {
	case pb.MsgVote, pb.MsgPreVote:
		return "vote request"
	case pb.MsgVoteResp, pb.MsgPreVoteResp:
		if message.GetReject() {
			return "rejected vote"
		}
		return "granted vote"
	case pb.MsgApp:
		return "AppendEntries (replicate log)"
	case pb.MsgAppResp:
		return "AppendEntries response"
	case pb.MsgHeartbeat:
		return ""
	case pb.MsgHeartbeatResp:
		return ""
	case pb.MsgSnap:
		return "snapshot transfer"
	case pb.MsgTimeoutNow:
		return "leadership-transfer request"
	default:
		return message.GetType().String()
	}
}

func stopCluster(drivers map[uint64]*node.Driver) {
	for _, driver := range drivers {
		driver.Stop()
	}
}

func waitForNodes(runErrors <-chan error) {
	for i := 0; i < nodeCount; i++ {
		<-runErrors
	}
}
