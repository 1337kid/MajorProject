package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/1337kid/MajorProject/internal/node"
	"github.com/1337kid/MajorProject/internal/transport"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

const (
	serCount  = 3
	lorCount  = 2
	nodeCount = serCount + lorCount
)

type demoNode struct {
	id        uint64
	role      raft.ReplicaRole
	wal       *node.WAL
	transport *transport.TCPTransport
	driver    *node.Driver
	applier   *demoApplier
	done      chan error
	tickStop  context.CancelFunc
}

type demoApplier struct {
	id      uint64
	mu      sync.Mutex
	entries map[string]struct{}
}

func (a *demoApplier) Apply(entries []*pb.Entry) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, entry := range entries {
		command := string(entry.GetData())
		a.entries[command] = struct{}{}
		fmt.Printf("[apply] SER node %d applied committed entry %d: %s\n",
			a.id, entry.GetIndex(), command)
	}
	return nil
}

func (a *demoApplier) has(command string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, ok := a.entries[command]
	return ok
}

type loggingTransport struct {
	id        uint64
	role      raft.ReplicaRole
	peerRoles map[uint64]raft.ReplicaRole
	transport *transport.TCPTransport
}

func (t *loggingTransport) Send(messages []*pb.Message) error {
	for _, message := range messages {
		if description := messageDescription(message); description != "" {
			fmt.Printf("[TCP send] %s node %d -> %s node %d: %s\n",
				roleName(t.role), t.id, roleName(t.peerRoles[message.GetTo()]),
				message.GetTo(), description)
		}
	}
	return t.transport.Send(messages)
}

type loggingHandler struct {
	id        uint64
	role      raft.ReplicaRole
	peerRoles map[uint64]raft.ReplicaRole
	driver    *node.Driver
}

func (h *loggingHandler) Step(ctx context.Context, message *pb.Message) error {
	if description := messageDescription(message); description != "" {
		fmt.Printf("[TCP recv] %s node %d received %s from %s node %d\n",
			roleName(h.role), h.id, description,
			roleName(h.peerRoles[message.GetFrom()]), message.GetFrom())
	}
	return h.driver.Step(ctx, message)
}

type readStateReporter struct {
	id     uint64
	states chan<- raft.ReadState
}

func (r *readStateReporter) HandleReadStates(states []raft.ReadState) {
	for _, state := range states {
		fmt.Printf("[read] SER node %d got ReadIndex confirmation: index=%d request=%q\n",
			r.id, state.Index, string(state.RequestCtx))
		select {
		case r.states <- state:
		default:
		}
	}
}

type lifecycleLogger struct {
	id   uint64
	role raft.ReplicaRole
	mu   sync.Mutex
	term uint64
}

func (l *lifecycleLogger) ObserveSoftState(state *raft.SoftState) {
	if state.RaftState == raft.StateLeader {
		fmt.Printf("[election] %s node %d became Raft leader\n", roleName(l.role), l.id)
	} else if state.Lead != 0 {
		fmt.Printf("[election] %s node %d recognizes node %d as leader\n",
			roleName(l.role), l.id, state.Lead)
	}
}

func (l *lifecycleLogger) ObserveStatus(status raft.Status) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if status.GetTerm() != l.term {
		l.term = status.GetTerm()
		fmt.Printf("[term] %s node %d entered term %d\n", roleName(l.role), l.id, l.term)
	}
}

func main() {
	if err := runDemo(); err != nil {
		fmt.Fprintln(os.Stderr, "cluster demo failed:", err)
		os.Exit(1)
	}
}

func runDemo() error {
	raft.SetLogger(&raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)})

	fmt.Println("=== Five-node ALO-Consensus cluster over TCP ===")
	fmt.Printf("[setup] %d voting replicas: %d SER + %d LOR; majority quorum = %d\n",
		nodeCount, serCount, lorCount, nodeCount/2+1)
	fmt.Println("[setup] Every node has its own file-backed consensus WAL.")
	fmt.Println("[setup] SERs apply committed entries; LORs vote and persist logs but skip state-machine application.")

	walDir, err := os.MkdirTemp("", "alo-cluster-demo-*")
	if err != nil {
		return fmt.Errorf("create temporary WAL directory: %w", err)
	}
	defer os.RemoveAll(walDir)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	nodes := make(map[uint64]*demoNode, nodeCount)
	cleanup := func() {
		cancel()
		for _, clusterNode := range nodes {
			if clusterNode.tickStop != nil {
				clusterNode.tickStop()
			}
			if clusterNode.driver != nil {
				clusterNode.driver.Stop()
			}
		}
		for _, clusterNode := range nodes {
			if clusterNode.done != nil {
				<-clusterNode.done
			}
			if clusterNode.transport != nil {
				if err := clusterNode.transport.Close(); err != nil {
					fmt.Fprintf(os.Stderr, "[shutdown] close TCP node %d: %v\n", clusterNode.id, err)
				}
			}
			if clusterNode.wal != nil {
				if err := clusterNode.wal.Close(); err != nil {
					fmt.Fprintf(os.Stderr, "[shutdown] close WAL for node %d: %v\n", clusterNode.id, err)
				}
			}
		}
	}
	defer cleanup()

	roles := make(map[uint64]raft.ReplicaRole, nodeCount)
	addresses := make(map[uint64]string, nodeCount)
	for id := uint64(1); id <= nodeCount; id++ {
		role := raft.ReplicaRoleSER
		if id > serCount {
			role = raft.ReplicaRoleLOR
		}
		roles[id] = role

		tcpTransport, err := transport.NewTCP(transport.Config{
			LocalID:               id,
			ListenAddr:            "127.0.0.1:0",
			DialTimeout:           300 * time.Millisecond,
			WriteTimeout:          time.Second,
			InitialReconnectDelay: 25 * time.Millisecond,
			MaxReconnectDelay:     250 * time.Millisecond,
		})
		if err != nil {
			return fmt.Errorf("create TCP transport for node %d: %w", id, err)
		}

		walPath := filepath.Join(walDir, fmt.Sprintf("node-%d.wal", id))
		wal, err := node.OpenWAL(walPath)
		if err != nil {
			_ = tcpTransport.Close()
			return fmt.Errorf("open WAL for node %d: %w", id, err)
		}
		clusterNode := &demoNode{
			id:        id,
			role:      role,
			wal:       wal,
			transport: tcpTransport,
		}
		if role == raft.ReplicaRoleSER {
			clusterNode.applier = &demoApplier{id: id, entries: make(map[string]struct{})}
		}
		nodes[id] = clusterNode
		addresses[id] = tcpTransport.Addr().String()
		fmt.Printf("[setup] node %d configured as %s, listening on %s\n",
			id, roleName(role), addresses[id])
	}

	for _, clusterNode := range nodes {
		for peerID, address := range addresses {
			if peerID == clusterNode.id {
				continue
			}
			if err := clusterNode.transport.SetPeer(peerID, address); err != nil {
				return fmt.Errorf("configure node %d TCP peer %d: %w", clusterNode.id, peerID, err)
			}
		}
	}

	peers := make([]raft.Peer, 0, nodeCount)
	for id := uint64(1); id <= nodeCount; id++ {
		peers = append(peers, raft.Peer{ID: id})
	}
	readStates := make(chan raft.ReadState, 4)

	for _, clusterNode := range nodes {
		rawNode := raft.StartNode(&raft.Config{
			ID:              clusterNode.id,
			ElectionTick:    10,
			HeartbeatTick:   1,
			Storage:         clusterNode.wal,
			MaxSizePerMsg:   ^uint64(0),
			MaxInflightMsgs: 256,
			ReplicaRole:     clusterNode.role,
		}, peers)

		var applier node.Applier
		if clusterNode.applier != nil {
			applier = clusterNode.applier
		}
		clusterNode.driver = node.New(node.Options{
			Node: rawNode,
			Role: clusterNode.role,
			Log:  clusterNode.wal,
			Transport: &loggingTransport{
				id:        clusterNode.id,
				role:      clusterNode.role,
				peerRoles: roles,
				transport: clusterNode.transport,
			},
			Applier:    applier,
			ReadStates: &readStateReporter{id: clusterNode.id, states: readStates},
			Observer:   &lifecycleLogger{id: clusterNode.id, role: clusterNode.role},
		})
		clusterNode.transport.SetHandler(&loggingHandler{
			id:        clusterNode.id,
			role:      clusterNode.role,
			peerRoles: roles,
			driver:    clusterNode.driver,
		})
		clusterNode.transport.SetReporter(clusterNode.driver)
		if err := clusterNode.transport.Start(); err != nil {
			return fmt.Errorf("start TCP transport for node %d: %w", clusterNode.id, err)
		}

		clusterNode.done = make(chan error, 1)
		go func(cn *demoNode) {
			clusterNodeErr := cn.driver.Run()
			if clusterNodeErr != nil && !errors.Is(clusterNodeErr, raft.ErrStopped) {
				fmt.Printf("[node %d] driver stopped: %v\n", cn.id, clusterNodeErr)
			}
			cn.done <- clusterNodeErr
		}(clusterNode)
		startTicker(ctx, clusterNode)
	}

	leaderID := waitForLeader(ctx, nodes, 5*time.Second)
	if leaderID == 0 {
		return errors.New("no leader elected within five seconds")
	}
	if roles[leaderID] == raft.ReplicaRoleLOR {
		fmt.Printf("[leadership] LOR node %d won the election but cannot serve writes; transferring leadership to an up-to-date SER\n", leaderID)
		targetID := mostUpToDateSER(nodes, leaderID)
		if targetID == 0 {
			return errors.New("no SER is available as a leadership-transfer target")
		}
		nodes[leaderID].driver.TransferLeadership(ctx, leaderID, targetID)
		leaderID = waitForSERLeader(ctx, nodes, 5*time.Second)
		if leaderID == 0 {
			return errors.New("leadership did not move to a SER; refusing client write")
		}
	}
	fmt.Printf("[cluster] %s node %d is the write-serving leader\n", roleName(roles[leaderID]), leaderID)

	command := "PUT key=demo value=hello"
	fmt.Printf("[client] proposing %q to node %d\n", command, leaderID)
	if err := nodes[leaderID].driver.Propose(ctx, []byte(command)); err != nil {
		return fmt.Errorf("propose demo write: %w", err)
	}
	if !waitForWrite(ctx, nodes, command, 5*time.Second) {
		return errors.New("timed out waiting for SER application and LOR log progress")
	}

	fmt.Println("[client] requesting ReadIndex; the demo confirms a safe read point but does not execute RocksDB GET")
	if err := nodes[leaderID].driver.ReadIndex(ctx, []byte("demo-read")); err != nil {
		return fmt.Errorf("request ReadIndex: %w", err)
	}
	if !waitForRead(ctx, nodes[leaderID].driver, readStates, 3*time.Second) {
		return errors.New("timed out waiting for ReadIndex confirmation")
	}

	printFinalState(nodes)
	return nil
}

func startTicker(ctx context.Context, clusterNode *demoNode) {
	tickCtx, stop := context.WithCancel(ctx)
	clusterNode.tickStop = stop
	go func() {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-tickCtx.Done():
				return
			case <-ticker.C:
				if err := clusterNode.driver.Tick(tickCtx); err != nil &&
					!errors.Is(err, node.ErrStopped) && !errors.Is(err, context.Canceled) {
					fmt.Printf("[node %d] tick failed: %v\n", clusterNode.id, err)
				}
			}
		}
	}()
}

func waitForLeader(ctx context.Context, nodes map[uint64]*demoNode, timeout time.Duration) uint64 {
	fmt.Println("[election] waiting for a candidate to receive a majority of votes")
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		for id, clusterNode := range nodes {
			if clusterNode.driver.Status().RaftState == raft.StateLeader {
				return id
			}
		}
		select {
		case <-ctx.Done():
			return 0
		case <-deadline.C:
			return 0
		case <-ticker.C:
		}
	}
}

func waitForSERLeader(ctx context.Context, nodes map[uint64]*demoNode, timeout time.Duration) uint64 {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		for id, clusterNode := range nodes {
			if clusterNode.role == raft.ReplicaRoleSER &&
				clusterNode.driver.Status().RaftState == raft.StateLeader {
				return id
			}
		}
		select {
		case <-ctx.Done():
			return 0
		case <-deadline.C:
			return 0
		case <-ticker.C:
		}
	}
}

func mostUpToDateSER(nodes map[uint64]*demoNode, leaderID uint64) uint64 {
	var selected uint64
	var highestMatch uint64
	progress := nodes[leaderID].driver.Status().Progress
	for id, clusterNode := range nodes {
		if clusterNode.role != raft.ReplicaRoleSER {
			continue
		}
		match := progress[id].Match
		if selected == 0 || match > highestMatch {
			selected = id
			highestMatch = match
		}
	}
	return selected
}

func waitForWrite(ctx context.Context, nodes map[uint64]*demoNode, command string, timeout time.Duration) bool {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		allSERsApplied := true
		var appliedIndex uint64
		for _, clusterNode := range nodes {
			index := clusterNode.driver.StateAppliedIndex()
			if clusterNode.role == raft.ReplicaRoleSER {
				if !clusterNode.applier.has(command) {
					allSERsApplied = false
				}
				if index > appliedIndex {
					appliedIndex = index
				}
			}
		}
		allLORsProcessed := true
		for _, clusterNode := range nodes {
			if clusterNode.role == raft.ReplicaRoleLOR &&
				clusterNode.driver.RaftProcessedIndex() < appliedIndex {
				allLORsProcessed = false
			}
		}
		if allSERsApplied && allLORsProcessed && appliedIndex > 0 {
			fmt.Printf("[quorum] all SERs applied the committed write; both LORs processed it without applying it (index %d)\n", appliedIndex)
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-deadline.C:
			return false
		case <-ticker.C:
		}
	}
}

func waitForRead(ctx context.Context, leader *node.Driver, readStates <-chan raft.ReadState, timeout time.Duration) bool {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return false
	case state := <-readStates:
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for leader.StateAppliedIndex() < state.Index {
			select {
			case <-ctx.Done():
				return false
			case <-timer.C:
				return false
			case <-ticker.C:
			}
		}
		fmt.Printf("[read] safe to read: leader applied index %d has reached ReadIndex %d\n",
			leader.StateAppliedIndex(), state.Index)
		return true
	}
}

func printFinalState(nodes map[uint64]*demoNode) {
	fmt.Println("[cluster] final replica progress:")
	for id := uint64(1); id <= nodeCount; id++ {
		clusterNode := nodes[id]
		status := clusterNode.driver.Status()
		fmt.Printf("  node %d (%s): raft=%s leader=%d committed-log-processed=%d state-machine-applied=%d\n",
			id, roleName(clusterNode.role), status.RaftState, status.Lead,
			clusterNode.driver.RaftProcessedIndex(), clusterNode.driver.StateAppliedIndex())
	}
}

func roleName(role raft.ReplicaRole) string {
	if role == raft.ReplicaRoleLOR {
		return "LOR"
	}
	return "SER"
}

func messageDescription(message *pb.Message) string {
	switch message.GetType() {
	case pb.MsgVote, pb.MsgPreVote:
		return "request for election vote"
	case pb.MsgVoteResp, pb.MsgPreVoteResp:
		if message.GetReject() {
			return "rejected election vote"
		}
		return "granted election vote"
	case pb.MsgApp:
		return fmt.Sprintf("replicate log entries (count=%d, commit=%d)",
			len(message.GetEntries()), message.GetCommit())
	case pb.MsgAppResp:
		return fmt.Sprintf("log replication acknowledged (index=%d, rejected=%t)",
			message.GetIndex(), message.GetReject())
	case pb.MsgSnap:
		return "send snapshot"
	case pb.MsgTimeoutNow:
		return "request leadership transfer"
	default:
		return ""
	}
}
