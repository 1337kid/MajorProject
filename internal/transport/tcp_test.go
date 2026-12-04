package transport

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/1337kid/MajorProject/internal/node"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

var _ node.Transport = (*TCPTransport)(nil)

type recordingHandler struct {
	mu   sync.Mutex
	msgs []*pb.Message
	ch   chan *pb.Message
}

func newRecordingHandler() *recordingHandler {
	return &recordingHandler{
		ch: make(chan *pb.Message, 64),
	}
}

func (h *recordingHandler) Step(_ context.Context, msg *pb.Message) error {
	cloned := proto.Clone(msg).(*pb.Message)
	h.mu.Lock()
	h.msgs = append(h.msgs, cloned)
	h.mu.Unlock()
	select {
	case h.ch <- cloned:
	default:
	}
	return nil
}

func (h *recordingHandler) snapshot() []*pb.Message {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]*pb.Message, len(h.msgs))
	copy(out, h.msgs)
	return out
}

type recordingReporter struct {
	mu          sync.Mutex
	unreachable []uint64
	snapStatus  []snapReport
}

type snapReport struct {
	id     uint64
	status raft.SnapshotStatus
}

func (r *recordingReporter) ReportUnreachable(id uint64) {
	r.mu.Lock()
	r.unreachable = append(r.unreachable, id)
	r.mu.Unlock()
}

func (r *recordingReporter) ReportSnapshot(id uint64, status raft.SnapshotStatus) {
	r.mu.Lock()
	r.snapStatus = append(r.snapStatus, snapReport{id: id, status: status})
	r.mu.Unlock()
}

func (r *recordingReporter) unreachableCount(id uint64) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	count := 0
	for _, got := range r.unreachable {
		if got == id {
			count++
		}
	}
	return count
}

func (r *recordingReporter) hasSnapshotFailure(id uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range r.snapStatus {
		if s.id == id && s.status == raft.SnapshotFailure {
			return true
		}
	}
	return false
}

func TestTCPTransportConfigAndLifecycleGuards(t *testing.T) {
	_, err := NewTCP(Config{LocalID: 0, ListenAddr: "127.0.0.1:0"})
	require.ErrorIs(t, err, ErrInvalidConfig)

	_, err = NewTCP(Config{LocalID: 1, ListenAddr: ""})
	require.ErrorIs(t, err, ErrInvalidConfig)

	tr, err := NewTCP(Config{LocalID: 1, ListenAddr: "127.0.0.1:0"})
	require.NoError(t, err)
	defer func() { require.NoError(t, tr.Close()) }()

	require.ErrorIs(t, tr.Start(), ErrMissingHandler)
	require.ErrorIs(t, tr.Send([]*pb.Message{{To: new(uint64(2))}}), ErrNotStarted)

	tr.SetHandler(newRecordingHandler())
	require.NoError(t, tr.Start())
	require.NoError(t, tr.Start()) // idempotent

	require.NoError(t, tr.Close())
	require.NoError(t, tr.Close()) // idempotent
	require.ErrorIs(t, tr.Send([]*pb.Message{{To: new(uint64(2))}}), ErrClosed)
	require.ErrorIs(t, tr.Start(), ErrClosed)
}

func TestTCPTransportBidirectionalSendReceive(t *testing.T) {
	h1 := newRecordingHandler()
	h2 := newRecordingHandler()

	t1, err := NewTCP(Config{LocalID: 1, ListenAddr: "127.0.0.1:0", Handler: h1})
	require.NoError(t, err)
	defer func() { require.NoError(t, t1.Close()) }()

	t2, err := NewTCP(Config{LocalID: 2, ListenAddr: "127.0.0.1:0", Handler: h2})
	require.NoError(t, err)
	defer func() { require.NoError(t, t2.Close()) }()

	require.NoError(t, t1.SetPeer(2, t2.Addr().String()))
	require.NoError(t, t2.SetPeer(1, t1.Addr().String()))
	require.NoError(t, t1.Start())
	require.NoError(t, t2.Start())

	want1to2 := &pb.Message{
		Type:    pb.MsgApp.Enum(),
		From:    new(uint64(1)),
		To:      new(uint64(2)),
		Term:    new(uint64(3)),
		LogTerm: new(uint64(2)),
		Index:   new(uint64(5)),
		Commit:  new(uint64(5)),
		Entries: []*pb.Entry{{
			Term:  new(uint64(3)),
			Index: new(uint64(6)),
			Type:  pb.EntryNormal.Enum(),
			Data:  []byte("put:k=v"),
		}},
	}
	require.NoError(t, t1.Send([]*pb.Message{want1to2}))

	select {
	case got := <-h2.ch:
		require.True(t, proto.Equal(want1to2, got))
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for message from node 1 to node 2")
	}

	want2to1 := &pb.Message{
		Type:  pb.MsgAppResp.Enum(),
		From:  new(uint64(2)),
		To:    new(uint64(1)),
		Term:  new(uint64(3)),
		Index: new(uint64(6)),
	}
	require.NoError(t, t2.Send([]*pb.Message{want2to1}))

	select {
	case got := <-h1.ch:
		require.True(t, proto.Equal(want2to1, got))
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for reply from node 2 to node 1")
	}
}

func TestTCPTransportSelfAndMisaddressedMessages(t *testing.T) {
	h1 := newRecordingHandler()
	h2 := newRecordingHandler()

	t1, err := NewTCP(Config{LocalID: 1, ListenAddr: "127.0.0.1:0", Handler: h1})
	require.NoError(t, err)
	defer func() { require.NoError(t, t1.Close()) }()

	t2, err := NewTCP(Config{LocalID: 2, ListenAddr: "127.0.0.1:0", Handler: h2})
	require.NoError(t, err)
	defer func() { require.NoError(t, t2.Close()) }()

	// Point peer 99 at t2's address so t2 receives a frame with To=99 (not LocalID=2).
	require.NoError(t, t1.SetPeer(99, t2.Addr().String()))
	require.NoError(t, t1.Start())
	require.NoError(t, t2.Start())

	selfMsg := &pb.Message{
		Type: pb.MsgHeartbeatResp.Enum(),
		From: new(uint64(1)),
		To:   new(uint64(1)),
		Term: new(uint64(1)),
	}
	misaddressed := &pb.Message{
		Type: pb.MsgHeartbeat.Enum(),
		From: new(uint64(1)),
		To:   new(uint64(99)),
		Term: new(uint64(1)),
	}
	validTo2 := &pb.Message{
		Type: pb.MsgHeartbeat.Enum(),
		From: new(uint64(1)),
		To:   new(uint64(2)),
		Term: new(uint64(1)),
	}
	require.ErrorIs(t, t2.SetPeer(2, t2.Addr().String()), ErrInvalidConfig)
	require.NoError(t, t1.SetPeer(2, t2.Addr().String()))

	require.NoError(t, t1.Send([]*pb.Message{selfMsg, misaddressed, validTo2}))

	select {
	case got := <-h1.ch:
		require.True(t, proto.Equal(selfMsg, got))
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for self message")
	}

	select {
	case got := <-h2.ch:
		require.True(t, proto.Equal(validTo2, got))
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for valid message on node 2")
	}
	require.Len(t, h2.snapshot(), 1)
}

func TestTCPTransportDropsCorruptInboundFrameAndKeepsServing(t *testing.T) {
	h := newRecordingHandler()
	tr, err := NewTCP(Config{LocalID: 1, ListenAddr: "127.0.0.1:0", Handler: h})
	require.NoError(t, err)
	defer func() { require.NoError(t, tr.Close()) }()
	require.NoError(t, tr.Start())

	// Send garbage bytes directly to the listener.
	badConn, err := net.Dial("tcp", tr.Addr().String())
	require.NoError(t, err)
	_, err = badConn.Write([]byte("NOT_A_VALID_RAFT_FRAME"))
	require.NoError(t, err)
	_ = badConn.Close()

	// Valid peer connection still works afterwards.
	goodConn, err := net.Dial("tcp", tr.Addr().String())
	require.NoError(t, err)
	defer func() { _ = goodConn.Close() }()

	want := &pb.Message{Type: pb.MsgVote.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(uint64(9))}
	require.NoError(t, EncodeMessage(goodConn, want, 0))

	select {
	case got := <-h.ch:
		require.True(t, proto.Equal(want, got))
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for valid message after corrupt connection")
	}
}

func TestTCPTransportUnreachablePeerDoesNotBlockLivePeers(t *testing.T) {
	// Find an unused port by binding and immediately closing a listener.
	closedLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	deadAddr := closedLn.Addr().String()
	require.NoError(t, closedLn.Close())

	h1 := newRecordingHandler()
	h2 := newRecordingHandler()
	rep1 := &recordingReporter{}

	t1, err := NewTCP(Config{
		LocalID:               1,
		ListenAddr:            "127.0.0.1:0",
		Handler:               h1,
		Reporter:              rep1,
		DialTimeout:           100 * time.Millisecond,
		InitialReconnectDelay: 20 * time.Millisecond,
		MaxReconnectDelay:     50 * time.Millisecond,
		SendQueueSize:         4,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, t1.Close()) }()

	t2, err := NewTCP(Config{LocalID: 2, ListenAddr: "127.0.0.1:0", Handler: h2})
	require.NoError(t, err)
	defer func() { require.NoError(t, t2.Close()) }()

	require.NoError(t, t1.SetPeer(2, t2.Addr().String()))
	require.NoError(t, t1.SetPeer(3, deadAddr))
	require.NoError(t, t1.Start())
	require.NoError(t, t2.Start())

	snapToDead := &pb.Message{
		Type: pb.MsgSnap.Enum(),
		From: new(uint64(1)),
		To:   new(uint64(3)),
		Term: new(uint64(2)),
		Snapshot: &pb.Snapshot{
			Metadata: &pb.SnapshotMetadata{Index: new(uint64(1)), Term: new(uint64(1))},
		},
	}
	liveMsg := &pb.Message{
		Type: pb.MsgHeartbeat.Enum(),
		From: new(uint64(1)),
		To:   new(uint64(2)),
		Term: new(uint64(2)),
	}

	require.NoError(t, t1.Send([]*pb.Message{snapToDead, liveMsg}))

	select {
	case got := <-h2.ch:
		require.True(t, proto.Equal(liveMsg, got))
	case <-time.After(2 * time.Second):
		t.Fatal("live peer delivery was blocked by dead peer")
	}

	require.Eventually(t, func() bool {
		return rep1.unreachableCount(3) > 0 && rep1.hasSnapshotFailure(3)
	}, 2*time.Second, 10*time.Millisecond)
}

func TestTCPTransportPeerRestartReconnects(t *testing.T) {
	h1 := newRecordingHandler()
	h2a := newRecordingHandler()

	t1, err := NewTCP(Config{
		LocalID:               1,
		ListenAddr:            "127.0.0.1:0",
		Handler:               h1,
		DialTimeout:           200 * time.Millisecond,
		InitialReconnectDelay: 20 * time.Millisecond,
		MaxReconnectDelay:     50 * time.Millisecond,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, t1.Close()) }()

	t2a, err := NewTCP(Config{LocalID: 2, ListenAddr: "127.0.0.1:0", Handler: h2a})
	require.NoError(t, err)
	p2Addr := t2a.Addr().String()

	require.NoError(t, t1.SetPeer(2, p2Addr))
	require.NoError(t, t1.Start())
	require.NoError(t, t2a.Start())

	first := &pb.Message{Type: pb.MsgHeartbeat.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(uint64(1))}
	require.NoError(t, t1.Send([]*pb.Message{first}))
	select {
	case got := <-h2a.ch:
		require.True(t, proto.Equal(first, got))
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial message")
	}

	// Shut down peer 2, wait for outbound connection close detection, and restart on the same address.
	require.NoError(t, t2a.Close())
	require.Eventually(t, func() bool {
		t1.mu.RLock()
		ps := t1.peers[2]
		t1.mu.RUnlock()
		return ps.getConn() == nil
	}, 2*time.Second, 5*time.Millisecond)

	h2b := newRecordingHandler()
	t2b, err := NewTCP(Config{LocalID: 2, ListenAddr: p2Addr, Handler: h2b})
	require.NoError(t, err)
	defer func() { require.NoError(t, t2b.Close()) }()
	require.NoError(t, t2b.Start())

	second := &pb.Message{Type: pb.MsgHeartbeat.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(uint64(2))}
	require.NoError(t, t1.Send([]*pb.Message{second}))

	select {
	case got := <-h2b.ch:
		require.True(t, proto.Equal(second, got))
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for message after peer restart")
	}
}

type idempotentApplier struct {
	mu      sync.Mutex
	applied uint64
	entries [][]byte
}

func (a *idempotentApplier) Apply(entries []*pb.Entry) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, e := range entries {
		if e.GetIndex() <= a.applied {
			continue
		}
		a.entries = append(a.entries, append([]byte(nil), e.GetData()...))
		a.applied = e.GetIndex()
	}
	return nil
}

func (a *idempotentApplier) has(want string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, e := range a.entries {
		if string(e) == want {
			return true
		}
	}
	return false
}

func TestALORaftClusterWithWALAndTCPTransport(t *testing.T) {
	raft.SetLogger(&raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)})

	type clusterNode struct {
		id      uint64
		role    raft.ReplicaRole
		walPath string
		wal     *node.WAL
		tr      *TCPTransport
		driver  *node.Driver
		applier *idempotentApplier
		cancel  context.CancelFunc
		done    chan error
	}

	roles := map[uint64]raft.ReplicaRole{
		1: raft.ReplicaRoleSER,
		2: raft.ReplicaRoleSER,
		3: raft.ReplicaRoleLOR,
	}
	peers := []raft.Peer{{ID: 1}, {ID: 2}, {ID: 3}}
	dir := t.TempDir()

	nodes := make(map[uint64]*clusterNode, len(roles))
	addrs := make(map[uint64]string, len(roles))

	for id, role := range roles {
		tr, err := NewTCP(Config{
			LocalID:               id,
			ListenAddr:            "127.0.0.1:0",
			DialTimeout:           200 * time.Millisecond,
			InitialReconnectDelay: 20 * time.Millisecond,
			MaxReconnectDelay:     100 * time.Millisecond,
		})
		require.NoError(t, err)
		addrs[id] = tr.Addr().String()

		walPath := filepath.Join(dir, fmt.Sprintf("node-%d.wal", id))
		wal, err := node.OpenWAL(walPath)
		require.NoError(t, err)

		var applier *idempotentApplier
		if role == raft.ReplicaRoleSER {
			applier = &idempotentApplier{}
		}

		nodes[id] = &clusterNode{
			id:      id,
			role:    role,
			walPath: walPath,
			wal:     wal,
			tr:      tr,
			applier: applier,
		}
	}

	startNode := func(cn *clusterNode, restart bool) {
		for peerID, addr := range addrs {
			if peerID == cn.id {
				continue
			}
			require.NoError(t, cn.tr.SetPeer(peerID, addr))
		}

		cfg := &raft.Config{
			ID:              cn.id,
			ElectionTick:    5,
			HeartbeatTick:   1,
			Storage:         cn.wal,
			MaxSizePerMsg:   ^uint64(0),
			MaxInflightMsgs: 256,
			ReplicaRole:     cn.role,
		}
		var raw raft.Node
		if restart {
			raw = raft.RestartNode(cfg)
		} else {
			raw = raft.StartNode(cfg, peers)
		}

		var driverApplier node.Applier
		if cn.applier != nil {
			driverApplier = cn.applier
		}
		driver := node.New(node.Options{
			Node:      raw,
			Role:      cn.role,
			Log:       cn.wal,
			Transport: cn.tr,
			Applier:   driverApplier,
		})
		cn.tr.SetHandler(driver)
		cn.tr.SetReporter(driver)
		require.NoError(t, cn.tr.Start())

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		cn.driver = driver
		cn.cancel = cancel
		cn.done = done

		go func() {
			done <- driver.Run()
		}()
		go func() {
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					_ = driver.Tick(ctx)
				}
			}
		}()
	}

	stopNode := func(cn *clusterNode) {
		if cn.cancel != nil {
			cn.cancel()
		}
		if cn.driver != nil {
			cn.driver.Stop()
		}
		if cn.done != nil {
			<-cn.done
		}
		if cn.tr != nil {
			_ = cn.tr.Close()
		}
		if cn.wal != nil {
			_ = cn.wal.Close()
		}
	}

	defer func() {
		for _, cn := range nodes {
			stopNode(cn)
		}
	}()

	for _, cn := range nodes {
		startNode(cn, false)
	}

	// Wait for an elected leader; if the LOR won, transfer leadership to SER 1.
	var leaderID uint64
	require.Eventually(t, func() bool {
		for id, cn := range nodes {
			if cn.driver.Status().RaftState == raft.StateLeader {
				leaderID = id
				return true
			}
		}
		return false
	}, 5*time.Second, 20*time.Millisecond)

	if roles[leaderID] == raft.ReplicaRoleLOR {
		nodes[leaderID].driver.TransferLeadership(context.Background(), leaderID, 1)
		require.Eventually(t, func() bool {
			for id, cn := range nodes {
				if roles[id] == raft.ReplicaRoleSER && cn.driver.Status().RaftState == raft.StateLeader {
					leaderID = id
					return true
				}
			}
			return false
		}, 5*time.Second, 20*time.Millisecond)
	}

	// Propose a command on the SER leader and confirm SERs apply while LOR skips apply.
	require.NoError(t, nodes[leaderID].driver.Propose(context.Background(), []byte("PUT k1=v1")))
	require.Eventually(t, func() bool {
		return nodes[1].applier.has("PUT k1=v1") &&
			nodes[2].applier.has("PUT k1=v1") &&
			nodes[3].driver.RaftProcessedIndex() >= nodes[leaderID].driver.StateAppliedIndex()
	}, 5*time.Second, 20*time.Millisecond)
	require.Equal(t, uint64(0), nodes[3].driver.StateAppliedIndex())

	// Pick a follower SER to crash and restart later.
	crashedID := uint64(2)
	if leaderID == 2 {
		crashedID = 1
	}
	crashed := nodes[crashedID]
	stopNode(crashed)

	// Remaining quorum (SER leader + LOR 3 = 2/3) must still commit new writes.
	require.NoError(t, nodes[leaderID].driver.Propose(context.Background(), []byte("PUT k2=v2")))
	require.Eventually(t, func() bool {
		return nodes[leaderID].applier.has("PUT k2=v2")
	}, 5*time.Second, 20*time.Millisecond)

	// Reopen WAL and TCPTransport on the same address and verify catch-up over TCP.
	reopenedWAL, err := node.OpenWAL(crashed.walPath)
	require.NoError(t, err)
	reopenedTR, err := NewTCP(Config{
		LocalID:               crashed.id,
		ListenAddr:            addrs[crashed.id],
		DialTimeout:           200 * time.Millisecond,
		InitialReconnectDelay: 20 * time.Millisecond,
		MaxReconnectDelay:     100 * time.Millisecond,
	})
	require.NoError(t, err)
	crashed.wal = reopenedWAL
	crashed.tr = reopenedTR
	startNode(crashed, true)

	require.Eventually(t, func() bool {
		return crashed.applier.has("PUT k1=v1") && crashed.applier.has("PUT k2=v2")
	}, 5*time.Second, 20*time.Millisecond)
}
