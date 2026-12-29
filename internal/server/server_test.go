package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/1337kid/MajorProject/internal/node"
	"github.com/1337kid/MajorProject/internal/protocol"
	"github.com/1337kid/MajorProject/internal/storage"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

type testNodeHandle struct {
	id       uint64
	role     raft.ReplicaRole
	dataDir  string
	raftAddr string
	httpAddr string
	cancel   context.CancelFunc
	done     chan error
}

func reservePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())
	return addr
}

func startTestCluster(t *testing.T, roles map[uint64]raft.ReplicaRole) map[uint64]*testNodeHandle {
	t.Helper()
	raft.SetLogger(&raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)})

	baseDir := t.TempDir()
	peers := make(map[uint64]string, len(roles))
	for id := range roles {
		peers[id] = reservePort(t)
	}

	handles := make(map[uint64]*testNodeHandle, len(roles))
	for id, role := range roles {
		h := startTestNode(t, id, role, filepath.Join(baseDir, fmt.Sprintf("node-%d", id)), peers[id], peers, roles)
		handles[id] = h
	}
	return handles
}

func startTestNode(
	t *testing.T,
	id uint64,
	role raft.ReplicaRole,
	dataDir, raftAddr string,
	peers map[uint64]string,
	roles map[uint64]raft.ReplicaRole,
) *testNodeHandle {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	readyCh := make(chan ReadyInfo, 1)
	done := make(chan error, 1)

	go func() {
		done <- Run(ctx, Config{
			ID:        id,
			Role:      role,
			RaftAddr:  raftAddr,
			HTTPAddr:  "127.0.0.1:0",
			DataDir:   dataDir,
			Peers:     peers,
			PeerRoles: roles,
			OnReady: func(info ReadyInfo) {
				readyCh <- info
			},
		})
	}()

	var info ReadyInfo
	select {
	case info = <-readyCh:
	case err := <-done:
		cancel()
		t.Fatalf("node %d exited before ready: %v", id, err)
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatalf("timed out waiting for node %d ready", id)
	}

	h := &testNodeHandle{
		id:       id,
		role:     role,
		dataDir:  dataDir,
		raftAddr: info.RaftAddr,
		httpAddr: info.HTTPAddr,
		cancel:   cancel,
		done:     done,
	}
	t.Cleanup(func() {
		stopTestNode(t, h)
	})
	return h
}

func stopTestNode(t *testing.T, h *testNodeHandle) {
	t.Helper()
	if h == nil || h.cancel == nil {
		return
	}
	h.cancel()
	select {
	case err := <-h.done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("node %d stopped with unexpected error: %v", h.id, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out stopping node %d", h.id)
	}
	h.cancel = nil
}

func doHTTP(t *testing.T, method, url string, body any) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		require.NoError(t, err)
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, reader)
	require.NoError(t, err)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, respBody
}

func waitForSERLeader(t *testing.T, handles map[uint64]*testNodeHandle, skipID uint64) *testNodeHandle {
	t.Helper()
	var leader *testNodeHandle
	require.Eventually(t, func() bool {
		for id, h := range handles {
			if id == skipID || h.cancel == nil || h.role != raft.ReplicaRoleSER {
				continue
			}
			client := &http.Client{Timeout: 500 * time.Millisecond}
			resp, err := client.Get("http://" + h.httpAddr + protocol.StatusPath)
			if err != nil {
				continue
			}
			var st protocol.StatusResponse
			err = json.NewDecoder(resp.Body).Decode(&st)
			_ = resp.Body.Close()
			if err == nil && st.RaftState == "StateLeader" && st.LeaderID == id {
				leader = h
				return true
			}
		}
		return false
	}, 10*time.Second, 50*time.Millisecond)
	return leader
}

func TestServerPutGetDeleteAndClientDedupAcrossRetriesAndRestart(t *testing.T) {
	roles := map[uint64]raft.ReplicaRole{
		1: raft.ReplicaRoleSER,
		2: raft.ReplicaRoleSER,
		3: raft.ReplicaRoleLOR,
	}
	handles := startTestCluster(t, roles)
	leader := waitForSERLeader(t, handles, 0)

	base := "http://" + leader.httpAddr

	// Partial client dedup fields must be rejected with 400 Bad Request.
	code, _ := doHTTP(t, http.MethodPut, base+"/kv/alpha", protocol.PutRequest{
		Value:    []byte("bad"),
		ClientID: 42,
	})
	require.Equal(t, http.StatusBadRequest, code)

	// 1. PUT (client=42, seq=1) -> 200 OK.
	code, raw := doHTTP(t, http.MethodPut, base+"/kv/alpha", protocol.PutRequest{
		Value:       []byte("v1"),
		ClientID:    42,
		SequenceNum: 1,
	})
	require.Equal(t, http.StatusOK, code)
	var putResp1 protocol.MutationResponse
	require.NoError(t, json.Unmarshal(raw, &putResp1))
	require.True(t, putResp1.Success)
	require.Greater(t, putResp1.AppliedIndex, uint64(0))

	// Linearizable GET returns v1.
	code, raw = doHTTP(t, http.MethodGet, base+"/kv/alpha", nil)
	require.Equal(t, http.StatusOK, code)
	var getResp protocol.KVResponse
	require.NoError(t, json.Unmarshal(raw, &getResp))
	require.True(t, getResp.Found)
	require.Equal(t, []byte("v1"), getResp.Value)

	// 2. Retry exact same (client=42, seq=1) even with a different payload:
	// must be idempotent (same applied_index) and MUST NOT overwrite "v1".
	code, raw = doHTTP(t, http.MethodPut, base+"/kv/alpha", protocol.PutRequest{
		Value:       []byte("should-not-overwrite"),
		ClientID:    42,
		SequenceNum: 1,
	})
	require.Equal(t, http.StatusOK, code)
	var retryResp protocol.MutationResponse
	require.NoError(t, json.Unmarshal(raw, &retryResp))
	require.True(t, retryResp.Success)
	require.Equal(t, putResp1.AppliedIndex, retryResp.AppliedIndex)

	code, raw = doHTTP(t, http.MethodGet, base+"/kv/alpha", nil)
	require.Equal(t, http.StatusOK, code)
	require.NoError(t, json.Unmarshal(raw, &getResp))
	require.Equal(t, []byte("v1"), getResp.Value)

	// 3. Advance to seq=2 (PUT v2), then seq=3 (DELETE).
	code, raw = doHTTP(t, http.MethodPut, base+"/kv/alpha", protocol.PutRequest{
		Value:       []byte("v2"),
		ClientID:    42,
		SequenceNum: 2,
	})
	require.Equal(t, http.StatusOK, code)

	code, raw = doHTTP(t, http.MethodDelete, base+"/kv/alpha", protocol.DeleteRequest{
		ClientID:    42,
		SequenceNum: 3,
	})
	require.Equal(t, http.StatusOK, code)
	var delResp protocol.MutationResponse
	require.NoError(t, json.Unmarshal(raw, &delResp))
	require.True(t, delResp.Success)

	// Retry DELETE (client=42, seq=3) -> idempotent 200 OK with original index.
	code, raw = doHTTP(t, http.MethodDelete, base+"/kv/alpha", protocol.DeleteRequest{
		ClientID:    42,
		SequenceNum: 3,
	})
	require.Equal(t, http.StatusOK, code)
	require.NoError(t, json.Unmarshal(raw, &retryResp))
	require.Equal(t, delResp.AppliedIndex, retryResp.AppliedIndex)

	// Stale seq=1 PUT must be rejected with 409 Conflict and must NOT resurrect alpha.
	code, _ = doHTTP(t, http.MethodPut, base+"/kv/alpha", protocol.PutRequest{
		Value:       []byte("resurrected"),
		ClientID:    42,
		SequenceNum: 1,
	})
	require.Equal(t, http.StatusConflict, code)

	code, raw = doHTTP(t, http.MethodGet, base+"/kv/alpha", nil)
	require.Equal(t, http.StatusOK, code)
	require.NoError(t, json.Unmarshal(raw, &getResp))
	require.False(t, getResp.Found)

	// 4. Crash/stop the current SER leader and fail over to the other SER.
	oldLeaderID := leader.id
	stopTestNode(t, leader)

	newLeader := waitForSERLeader(t, handles, oldLeaderID)
	newBase := "http://" + newLeader.httpAddr

	// Retry (client=42, seq=3) against the new SER leader -> still idempotent 200 OK!
	code, raw = doHTTP(t, http.MethodDelete, newBase+"/kv/alpha", protocol.DeleteRequest{
		ClientID:    42,
		SequenceNum: 3,
	})
	require.Equal(t, http.StatusOK, code)
	require.NoError(t, json.Unmarshal(raw, &retryResp))
	require.Equal(t, delResp.AppliedIndex, retryResp.AppliedIndex)

	// Stale (client=42, seq=2) against the new SER leader -> 409 Conflict.
	code, _ = doHTTP(t, http.MethodPut, newBase+"/kv/alpha", protocol.PutRequest{
		Value:       []byte("stale-after-failover"),
		ClientID:    42,
		SequenceNum: 2,
	})
	require.Equal(t, http.StatusConflict, code)

	// Anonymous write (no client_id/sequence_num) after failover works cleanly.
	code, _ = doHTTP(t, http.MethodPut, newBase+"/kv/beta", protocol.PutRequest{
		Value: []byte("anon-ok"),
	})
	require.Equal(t, http.StatusOK, code)
	code, raw = doHTTP(t, http.MethodGet, newBase+"/kv/beta", nil)
	require.Equal(t, http.StatusOK, code)
	require.NoError(t, json.Unmarshal(raw, &getResp))
	require.True(t, getResp.Found)
	require.Equal(t, []byte("anon-ok"), getResp.Value)
}

func TestServerLORAndFollowerRejectReadsAndWritesAndLORSkipsRocksDB(t *testing.T) {
	roles := map[uint64]raft.ReplicaRole{
		1: raft.ReplicaRoleSER,
		2: raft.ReplicaRoleSER,
		3: raft.ReplicaRoleLOR,
	}
	handles := startTestCluster(t, roles)
	leader := waitForSERLeader(t, handles, 0)

	var followerSER *testNodeHandle
	for id, h := range handles {
		if h.role == raft.ReplicaRoleSER && id != leader.id {
			followerSER = h
			break
		}
	}
	require.NotNil(t, followerSER)
	lor := handles[3]

	// LOR rejects PUT, GET, DELETE with 503 and creates no RocksDB directory.
	lorBase := "http://" + lor.httpAddr
	for _, tc := range []struct {
		method string
		body   any
	}{
		{http.MethodPut, protocol.PutRequest{Value: []byte("x")}},
		{http.MethodGet, nil},
		{http.MethodDelete, nil},
	} {
		code, raw := doHTTP(t, tc.method, lorBase+"/kv/k", tc.body)
		require.Equal(t, http.StatusServiceUnavailable, code)
		var errResp protocol.ErrorResponse
		require.NoError(t, json.Unmarshal(raw, &errResp))
		require.Equal(t, leader.id, errResp.LeaderID)
	}
	_, err := os.Stat(filepath.Join(lor.dataDir, "rocksdb"))
	require.True(t, os.IsNotExist(err), "LOR must never create RocksDB storage")

	// Follower SER rejects PUT, GET, DELETE with 409 Conflict and leader hint.
	folBase := "http://" + followerSER.httpAddr
	for _, tc := range []struct {
		method string
		body   any
	}{
		{http.MethodPut, protocol.PutRequest{Value: []byte("x")}},
		{http.MethodGet, nil},
		{http.MethodDelete, nil},
	} {
		code, raw := doHTTP(t, tc.method, folBase+"/kv/k", tc.body)
		require.Equal(t, http.StatusConflict, code)
		var errResp protocol.ErrorResponse
		require.NoError(t, json.Unmarshal(raw, &errResp))
		require.Equal(t, leader.id, errResp.LeaderID)
	}
}

type noopTransport struct{}

func (noopTransport) Send([]*pb.Message) error { return nil }

func TestStateMachineApplierDeduplicatesConcurrentDuplicateRaftEntries(t *testing.T) {
	db, err := storage.Open(storage.Config{Dir: filepath.Join(t.TempDir(), "rocks")})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	a := newAPI(1, raft.ReplicaRoleSER, db)
	applier, err := newStateMachineApplier(db, a)
	require.NoError(t, err)

	// Register a pending HTTP waiter for (client=77, seq=1).
	ch := make(chan appliedResult, 1)
	a.mu.Lock()
	a.pending[requestKey{clientID: 77, sequence: 1}] = ch
	a.mu.Unlock()

	p1, err := protocol.EncodeCommand(protocol.NewPutCommand([]byte("k"), []byte("first"), 77, 1))
	require.NoError(t, err)
	p2, err := protocol.EncodeCommand(protocol.NewPutCommand([]byte("k"), []byte("duplicate-overwrite"), 77, 1))
	require.NoError(t, err)

	require.NoError(t, applier.Apply([]*pb.Entry{
		{Index: new(uint64(1)), Term: new(uint64(1)), Type: pb.EntryNormal.Enum(), Data: p1},
	}))
	res := <-ch
	require.NoError(t, res.err)
	require.Equal(t, uint64(1), res.index)

	// Simulate a duplicate entry committed at index 2 for the same (client=77, seq=1).
	ch2 := make(chan appliedResult, 1)
	a.mu.Lock()
	a.pending[requestKey{clientID: 77, sequence: 1}] = ch2
	a.mu.Unlock()

	require.NoError(t, applier.Apply([]*pb.Entry{
		{Index: new(uint64(2)), Term: new(uint64(1)), Type: pb.EntryNormal.Enum(), Data: p2},
	}))
	res2 := <-ch2
	require.NoError(t, res2.err)
	require.Equal(t, uint64(1), res2.index)

	got, err := db.Get([]byte("k"))
	require.NoError(t, err)
	require.Equal(t, []byte("first"), got)
}

func TestReadFailsFastWhenLeadershipLostWhileWaiting(t *testing.T) {
	raft.SetLogger(&raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)})

	dir := t.TempDir()
	db, err := storage.Open(storage.Config{Dir: filepath.Join(dir, "rocks")})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	wal, err := node.OpenWAL(filepath.Join(dir, "raft.wal"))
	require.NoError(t, err)
	defer func() { _ = wal.Close() }()

	raw := raft.StartNode(&raft.Config{
		ID:              1,
		ElectionTick:    5,
		HeartbeatTick:   1,
		Storage:         wal,
		MaxSizePerMsg:   ^uint64(0),
		MaxInflightMsgs: 256,
		ReplicaRole:     raft.ReplicaRoleSER,
	}, []raft.Peer{{ID: 1}, {ID: 2}})

	a := newAPI(1, raft.ReplicaRoleSER, db)
	applier, err := newStateMachineApplier(db, a)
	require.NoError(t, err)
	driver := node.New(node.Options{
		Node:       raw,
		Role:       raft.ReplicaRoleSER,
		Log:        wal,
		Transport:  noopTransport{},
		Applier:    applier,
		ReadStates: a,
		Observer:   a,
	})
	a.driver = driver

	done := make(chan error, 1)
	go func() { done <- driver.Run() }()
	defer func() {
		driver.Stop()
		<-done
	}()

	// Force node 1 to campaign; without node 2 it stays candidate (not leader).
	// Even if a request waits in readWait, ObserveSoftState(follower) fails it immediately.
	mux := http.NewServeMux()
	a.Register(mux)

	// Pretend node 1 was leader long enough to enter readWait, or wait on waitApplied
	// and verify ObserveSoftState unblocks readWait with 409 Conflict immediately.
	waitCh := make(chan readResultMsg, 1)
	a.mu.Lock()
	a.readWait["test-read"] = waitCh
	a.mu.Unlock()

	a.ObserveSoftState(&raft.SoftState{Lead: 2, RaftState: raft.StateFollower})

	select {
	case msg := <-waitCh:
		require.ErrorIs(t, msg.err, errNotLeader)
		require.Equal(t, uint64(2), msg.leaderID)
	case <-time.After(time.Second):
		t.Fatal("ObserveSoftState did not fail pending ReadIndex waiter immediately")
	}

	// Single-node GET while not leader returns 409 Conflict immediately.
	req := httptest.NewRequest(http.MethodGet, "/kv/missing", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	require.Equal(t, http.StatusConflict, rec.Code)
}

func TestWaitAppliedWakesOnCommitAndBlocksUntilApplied(t *testing.T) {
	raft.SetLogger(&raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)})

	dir := t.TempDir()
	db, err := storage.Open(storage.Config{Dir: filepath.Join(dir, "rocks")})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	wal, err := node.OpenWAL(filepath.Join(dir, "raft.wal"))
	require.NoError(t, err)
	defer func() { _ = wal.Close() }()

	raw := raft.StartNode(&raft.Config{
		ID:              1,
		ElectionTick:    5,
		HeartbeatTick:   1,
		Storage:         wal,
		MaxSizePerMsg:   ^uint64(0),
		MaxInflightMsgs: 256,
		ReplicaRole:     raft.ReplicaRoleSER,
	}, []raft.Peer{{ID: 1}})

	a := newAPI(1, raft.ReplicaRoleSER, db)
	applier, err := newStateMachineApplier(db, a)
	require.NoError(t, err)
	driver := node.New(node.Options{
		Node:       raw,
		Role:       raft.ReplicaRoleSER,
		Log:        wal,
		Transport:  noopTransport{},
		Applier:    applier,
		ReadStates: a,
		Observer:   a,
	})
	a.driver = driver

	done := make(chan error, 1)
	go func() { done <- driver.Run() }()
	defer func() {
		driver.Stop()
		<-done
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Elect single-node SER leader.
	require.Eventually(t, func() bool {
		_ = driver.Tick(ctx)
		return driver.Status().RaftState == raft.StateLeader
	}, 2*time.Second, 5*time.Millisecond)

	// Wait until leader's initial entries are applied.
	require.Eventually(t, func() bool {
		return driver.StateAppliedIndex() >= 2
	}, 2*time.Second, 5*time.Millisecond)

	target := driver.StateAppliedIndex() + 1
	waitErr := make(chan error, 1)
	go func() {
		waitErr <- a.waitApplied(ctx, target)
	}()

	// waitApplied must remain blocked before target is applied.
	select {
	case err := <-waitErr:
		t.Fatalf("waitApplied returned early before index %d applied: %v", target, err)
	case <-time.After(30 * time.Millisecond):
	}

	// Propose a command at target; waitApplied must wake and succeed.
	cmd, err := protocol.EncodeCommand(protocol.NewPutCommand([]byte("k"), []byte("v"), 55, 1))
	require.NoError(t, err)
	require.NoError(t, driver.Propose(ctx, cmd))

	select {
	case err := <-waitErr:
		require.NoError(t, err)
		require.GreaterOrEqual(t, driver.StateAppliedIndex(), target)
	case <-time.After(2 * time.Second):
		t.Fatal("waitApplied did not wake after entry applied")
	}
}
