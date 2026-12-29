package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/1337kid/MajorProject/internal/node"
	"github.com/1337kid/MajorProject/internal/protocol"
	"github.com/1337kid/MajorProject/internal/storage"
	"github.com/1337kid/MajorProject/internal/transport"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

const maxRequestBodyBytes = 1 << 20

// Config contains the local node's settings for one Raft group.
type Config struct {
	ID        uint64
	Role      raft.ReplicaRole
	RaftAddr  string
	HTTPAddr  string
	DataDir   string
	Peers     map[uint64]string
	PeerRoles map[uint64]raft.ReplicaRole
}

// Run starts one Raft replica and its HTTP/JSON API until ctx is canceled.
func Run(ctx context.Context, cfg Config) error {
	if cfg.ID == 0 || cfg.RaftAddr == "" || cfg.HTTPAddr == "" || cfg.DataDir == "" {
		return errors.New("server: id, raft address, HTTP address, and data directory are required")
	}
	if cfg.Role != raft.ReplicaRoleSER && cfg.Role != raft.ReplicaRoleLOR {
		return fmt.Errorf("server: invalid replica role %d", cfg.Role)
	}
	if len(cfg.Peers) == 0 {
		return errors.New("server: at least one peer address is required")
	}
	for id, address := range cfg.Peers {
		if id == 0 || address == "" {
			return fmt.Errorf("server: invalid peer %d with address %q", id, address)
		}
	}
	for id := range cfg.PeerRoles {
		if _, ok := cfg.Peers[id]; !ok && id != cfg.ID {
			return fmt.Errorf("server: role configured for unknown peer %d", id)
		}
	}

	roles := make(map[uint64]raft.ReplicaRole, len(cfg.Peers)+1)
	for id := range cfg.Peers {
		role, ok := cfg.PeerRoles[id]
		if !ok {
			role = raft.ReplicaRoleSER
		}
		roles[id] = role
	}
	roles[cfg.ID] = cfg.Role

	wal, err := node.OpenWAL(cfg.DataDir + "/raft.wal")
	if err != nil {
		return err
	}
	defer func() { _ = wal.Close() }()

	var kv storage.Storage
	var applied uint64
	if cfg.Role == raft.ReplicaRoleSER {
		rocks, err := storage.Open(storage.Config{
			Dir:        cfg.DataDir + "/rocksdb",
			SyncWrites: true,
		})
		if err != nil {
			return err
		}
		kv = rocks
		defer func() { _ = rocks.Close() }()
		applied, err = rocks.AppliedIndex()
		if err != nil {
			return err
		}
	}

	peerIDs := make([]uint64, 0, len(roles))
	for id := range roles {
		peerIDs = append(peerIDs, id)
	}
	sort.Slice(peerIDs, func(i, j int) bool { return peerIDs[i] < peerIDs[j] })
	peers := make([]raft.Peer, 0, len(roles))
	for _, id := range peerIDs {
		role := roles[id]
		contextBytes, err := node.EncodeConfChangeRole(role)
		if err != nil {
			return err
		}
		peers = append(peers, raft.Peer{ID: id, Context: contextBytes})
	}

	tcpPeers := make(map[uint64]string, len(cfg.Peers))
	for id, address := range cfg.Peers {
		if id != cfg.ID {
			tcpPeers[id] = address
		}
	}
	tcp, err := transport.NewTCP(transport.Config{
		LocalID:    cfg.ID,
		ListenAddr: cfg.RaftAddr,
		Peers:      tcpPeers,
	})
	if err != nil {
		return err
	}
	defer func() { _ = tcp.Close() }()

	lastIndex, err := wal.LastIndex()
	if err != nil {
		return err
	}
	if applied > lastIndex {
		return fmt.Errorf("server: RocksDB applied index %d is ahead of WAL index %d", applied, lastIndex)
	}
	hardState, _, err := wal.InitialState()
	if err != nil {
		return err
	}
	if applied > hardState.GetCommit() {
		return fmt.Errorf("server: RocksDB applied index %d is ahead of committed WAL index %d", applied, hardState.GetCommit())
	}
	snapshot, err := wal.Snapshot()
	if err != nil {
		return err
	}
	snapshotIndex := snapshot.GetMetadata().GetIndex()
	if cfg.Role == raft.ReplicaRoleSER && applied < snapshotIndex {
		return fmt.Errorf("server: RocksDB applied index %d is behind WAL snapshot index %d; snapshot installation is required", applied, snapshotIndex)
	}
	raftConfig := &raft.Config{
		ID:              cfg.ID,
		ElectionTick:    10,
		HeartbeatTick:   1,
		Storage:         wal,
		Applied:         snapshotIndex,
		MaxSizePerMsg:   1 << 20,
		MaxInflightMsgs: 256,
		ReplicaRole:     cfg.Role,
	}

	var raftNode raft.Node
	if lastIndex == 0 && hardState.GetCommit() == 0 {
		raftNode = raft.StartNode(raftConfig, peers)
	} else {
		raftNode = raft.RestartNode(raftConfig)
	}

	rolesMap := node.NewRoleMap(roles)
	api := newAPI(cfg.ID, cfg.Role, kv)
	var nodeApplier node.Applier
	if cfg.Role == raft.ReplicaRoleSER {
		applier, err := newStateMachineApplier(kv, api)
		if err != nil {
			raftNode.Stop()
			return err
		}
		nodeApplier = applier
	}
	driver := node.New(node.Options{
		Node:                      raftNode,
		Role:                      cfg.Role,
		Roles:                     rolesMap,
		Log:                       wal,
		Transport:                 tcp,
		Applier:                   nodeApplier,
		ReadStates:                api,
		InitialRaftProcessedIndex: snapshotIndex,
		InitialAppliedIndex:       applied,
	})
	api.driver = driver

	tcp.SetHandler(driver)
	tcp.SetReporter(driver)
	if err := tcp.Start(); err != nil {
		raftNode.Stop()
		return err
	}

	driverCtx, stopDriver := context.WithCancel(ctx)
	defer stopDriver()
	driverDone := make(chan error, 1)
	go func() { driverDone <- driver.Run() }()

	tickDone := make(chan struct{})
	go func() {
		defer close(tickDone)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-driverCtx.Done():
				return
			case <-ticker.C:
				if err := driver.Tick(driverCtx); err != nil && !errors.Is(err, node.ErrStopped) &&
					!errors.Is(err, context.Canceled) {
					fmt.Printf("node %d: Raft tick failed: %v\n", cfg.ID, err)
				}
			}
		}
	}()

	if cfg.Role == raft.ReplicaRoleLOR {
		handoff := node.NewLORHandoff(node.LORHandoffOptions{
			Driver: driver,
			Roles:  rolesMap,
			OnTransfer: func(from, to uint64) {
				fmt.Printf("node %d (LOR): transferring leadership to SER node %d\n", from, to)
			},
		})
		go func() { _ = handoff.Run(driverCtx) }()
	}

	mux := http.NewServeMux()
	api.Register(mux)
	apiCtx, cancelAPI := context.WithCancel(context.Background())
	defer cancelAPI()
	httpServer := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext: func(net.Listener) context.Context {
			return apiCtx
		},
	}
	httpErr := make(chan error, 1)
	go func() {
		fmt.Printf("node %d (%s): HTTP listening on %s; Raft listening on %s\n",
			cfg.ID, roleName(cfg.Role), cfg.HTTPAddr, tcp.Addr())
		httpErr <- httpServer.ListenAndServe()
	}()

	var runErr error
	driverReturned := false
	select {
	case <-ctx.Done():
	case runErr = <-driverDone:
		driverReturned = true
		if runErr == nil {
			runErr = errors.New("server: Raft driver stopped unexpectedly")
		}
		api.failPending(runErr)
	case err := <-httpErr:
		if !errors.Is(err, http.ErrServerClosed) {
			runErr = err
		}
	}

	cancelAPI()
	api.failPending(context.Canceled)
	stopDriver()
	driver.Stop()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil && runErr == nil {
		runErr = err
	}
	<-tickDone
	if !driverReturned {
		if driverErr := <-driverDone; runErr == nil && driverErr != nil && !errors.Is(driverErr, raft.ErrStopped) {
			runErr = driverErr
		}
	}
	return runErr
}

type requestKey struct {
	clientID uint64
	sequence uint64
}

type appliedResult struct {
	index uint64
	err   error
}

type api struct {
	id       uint64
	role     raft.ReplicaRole
	driver   *node.Driver
	store    storage.Storage
	nextSeq  atomic.Uint64
	nextRead atomic.Uint64

	mu       sync.Mutex
	pending  map[requestKey]chan appliedResult
	readWait map[string]chan raft.ReadState
}

func newAPI(id uint64, role raft.ReplicaRole, store storage.Storage) *api {
	return &api{
		id:       id,
		role:     role,
		store:    store,
		pending:  make(map[requestKey]chan appliedResult),
		readWait: make(map[string]chan raft.ReadState),
	}
}

func (a *api) Register(mux *http.ServeMux) {
	mux.HandleFunc("PUT /kv/{key}", a.put)
	mux.HandleFunc("GET /kv/{key}", a.get)
	mux.HandleFunc("DELETE /kv/{key}", a.delete)
	mux.HandleFunc("GET /status", a.status)
}

func (a *api) put(w http.ResponseWriter, r *http.Request) {
	if !a.requireWriteLeader(w) {
		return
	}
	var request protocol.PutRequest
	if err := decodeJSONBody(w, r, &request); err != nil {
		writeError(w, http.StatusBadRequest, err.Error(), 0)
		return
	}
	key := requestKey{clientID: request.ClientID, sequence: request.SequenceNum}
	a.assignRequestID(&key)
	command := protocol.NewPutCommand([]byte(r.PathValue("key")), request.Value, key.clientID, key.sequence)
	a.proposeAndWait(w, r, command, key)
}

func (a *api) delete(w http.ResponseWriter, r *http.Request) {
	if !a.requireWriteLeader(w) {
		return
	}
	var request protocol.DeleteRequest
	if r.ContentLength != 0 {
		if err := decodeJSONBody(w, r, &request); err != nil {
			writeError(w, http.StatusBadRequest, err.Error(), 0)
			return
		}
	}
	key := requestKey{clientID: request.ClientID, sequence: request.SequenceNum}
	a.assignRequestID(&key)
	command := protocol.NewDeleteCommand([]byte(r.PathValue("key")), key.clientID, key.sequence)
	a.proposeAndWait(w, r, command, key)
}

func (a *api) get(w http.ResponseWriter, r *http.Request) {
	if a.role != raft.ReplicaRoleSER {
		writeError(w, http.StatusServiceUnavailable, "LOR replicas cannot serve reads", a.driver.Status().Lead)
		return
	}
	if !a.requireLeader(w) {
		return
	}
	readID := fmt.Sprintf("http-read-%d", a.nextRead.Add(1))
	readResult := make(chan raft.ReadState, 1)
	a.mu.Lock()
	a.readWait[readID] = readResult
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		delete(a.readWait, readID)
		a.mu.Unlock()
	}()

	if err := a.driver.ReadIndex(r.Context(), []byte(readID)); err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error(), a.driver.Status().Lead)
		return
	}
	var state raft.ReadState
	select {
	case state = <-readResult:
	case <-r.Context().Done():
		writeError(w, http.StatusGatewayTimeout, "read-index request timed out", a.driver.Status().Lead)
		return
	}
	if err := a.waitApplied(r.Context(), state.Index); err != nil {
		writeError(w, http.StatusGatewayTimeout, err.Error(), a.driver.Status().Lead)
		return
	}

	value, err := a.store.Get([]byte(r.PathValue("key")))
	if errors.Is(err, storage.ErrNotFound) {
		writeJSON(w, http.StatusOK, protocol.KVResponse{Key: []byte(r.PathValue("key")), Found: false})
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error(), 0)
		return
	}
	writeJSON(w, http.StatusOK, protocol.KVResponse{
		Key:   []byte(r.PathValue("key")),
		Value: value,
		Found: true,
	})
}

func (a *api) status(w http.ResponseWriter, _ *http.Request) {
	status := a.driver.Status()
	role, _ := node.FormatReplicaRole(a.role)
	writeJSON(w, http.StatusOK, protocol.StatusResponse{
		NodeID:             a.id,
		Role:               role,
		RaftState:          status.RaftState.String(),
		Term:               status.GetTerm(),
		LeaderID:           status.Lead,
		CommitIndex:        status.GetCommit(),
		RaftProcessedIndex: a.driver.RaftProcessedIndex(),
		StateAppliedIndex:  a.driver.StateAppliedIndex(),
		SnapshotIndex:      a.driver.SnapshotIndex(),
	})
}

func (a *api) requireWriteLeader(w http.ResponseWriter) bool {
	if a.role != raft.ReplicaRoleSER {
		writeError(w, http.StatusServiceUnavailable, "LOR replicas cannot accept writes", a.driver.Status().Lead)
		return false
	}
	return a.requireLeader(w)
}

func (a *api) requireLeader(w http.ResponseWriter) bool {
	status := a.driver.Status()
	if status.RaftState != raft.StateLeader || status.ID != a.id {
		writeError(w, http.StatusConflict, "request must be sent to the current SER leader", status.Lead)
		return false
	}
	return true
}

func (a *api) assignRequestID(key *requestKey) {
	if key.clientID == 0 {
		key.clientID = a.id
	}
	if key.sequence == 0 {
		key.sequence = a.nextSeq.Add(1)
	}
}

func (a *api) proposeAndWait(w http.ResponseWriter, r *http.Request, command protocol.Command, key requestKey) {
	data, err := protocol.EncodeCommand(command)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error(), 0)
		return
	}
	result := make(chan appliedResult, 1)
	a.mu.Lock()
	if _, exists := a.pending[key]; exists {
		a.mu.Unlock()
		writeError(w, http.StatusConflict, "client request is already in progress", 0)
		return
	}
	a.pending[key] = result
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		delete(a.pending, key)
		a.mu.Unlock()
	}()

	if err := a.driver.Propose(r.Context(), data); err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error(), a.driver.Status().Lead)
		return
	}
	select {
	case applied := <-result:
		if applied.err != nil {
			writeError(w, http.StatusInternalServerError, applied.err.Error(), 0)
			return
		}
		writeJSON(w, http.StatusOK, protocol.MutationResponse{
			AppliedIndex: applied.index,
			Success:      true,
		})
	case <-r.Context().Done():
		writeError(w, http.StatusGatewayTimeout, "timed out waiting for committed entry to apply", a.driver.Status().Lead)
	}
}

func (a *api) waitApplied(ctx context.Context, index uint64) error {
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	for a.driver.StateAppliedIndex() < index {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
	return nil
}

func (a *api) HandleReadStates(states []raft.ReadState) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, state := range states {
		channel := a.readWait[string(state.RequestCtx)]
		if channel != nil {
			select {
			case channel <- state:
			default:
			}
		}
	}
}

func (a *api) applied(command protocol.Command, index uint64) {
	if command.ClientID == 0 || command.SequenceNum == 0 {
		return
	}
	a.mu.Lock()
	channel := a.pending[requestKey{clientID: command.ClientID, sequence: command.SequenceNum}]
	a.mu.Unlock()
	if channel != nil {
		select {
		case channel <- appliedResult{index: index}:
		default:
		}
	}
}

func (a *api) failPending(err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, channel := range a.pending {
		select {
		case channel <- appliedResult{err: err}:
		default:
		}
	}
}

type stateMachineApplier struct {
	store storage.Storage
	api   *api
}

func newStateMachineApplier(store storage.Storage, api *api) (*stateMachineApplier, error) {
	if store == nil {
		return nil, errors.New("server: SER state machine requires RocksDB storage")
	}
	return &stateMachineApplier{store: store, api: api}, nil
}

func (a *stateMachineApplier) Apply(entries []*pb.Entry) error {
	for _, entry := range entries {
		var operations []storage.Operation
		if entry.GetType() == pb.EntryNormal {
			command, err := protocol.DecodeCommand(entry.GetData())
			if err != nil {
				return err
			}
			if command.EntryType == protocol.EntryNormalOp {
				switch command.OpType {
				case protocol.OpPut:
					operations = []storage.Operation{storage.PutOp(command.Key, command.Value)}
				case protocol.OpDelete:
					operations = []storage.Operation{storage.DeleteOp(command.Key)}
				default:
					return fmt.Errorf("server: unsupported operation %q", command.OpType)
				}
			}
			if err := a.store.ApplyBatch(operations, entry.GetIndex()); err != nil {
				return err
			}
			a.api.applied(command, entry.GetIndex())
			continue
		}
		if err := a.AdvanceAppliedIndex(entry.GetIndex()); err != nil {
			return err
		}
	}
	return nil
}

func (a *stateMachineApplier) AdvanceAppliedIndex(index uint64) error {
	return a.store.ApplyBatch(nil, index)
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, destination any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("request body must contain one JSON value")
		}
		return err
	}
	return nil
}

func writeError(w http.ResponseWriter, status int, message string, leaderID uint64) {
	writeJSON(w, status, protocol.ErrorResponse{Error: message, LeaderID: leaderID})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func roleName(role raft.ReplicaRole) string {
	name, err := node.FormatReplicaRole(role)
	if err != nil {
		return "unknown"
	}
	return name
}

var _ node.Applier = (*stateMachineApplier)(nil)
var _ node.AppliedIndexAdvancer = (*stateMachineApplier)(nil)
var _ node.ReadStateHandler = (*api)(nil)
