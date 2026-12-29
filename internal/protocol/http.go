package protocol

// HTTP API routes shared by cmd/server, cmd/client, and the shard router.
const (
	KVPathPrefix = "/kv/"
	StatusPath   = "/status"
)

// PutRequest is the JSON body for PUT /kv/{key}.
type PutRequest struct {
	Value       []byte `json:"value"`
	ClientID    uint64 `json:"client_id,omitempty"`
	SequenceNum uint64 `json:"sequence_num,omitempty"`
}

// DeleteRequest is the optional JSON body for DELETE /kv/{key}.
type DeleteRequest struct {
	ClientID    uint64 `json:"client_id,omitempty"`
	SequenceNum uint64 `json:"sequence_num,omitempty"`
}

// KVResponse is the JSON response for GET /kv/{key}.
type KVResponse struct {
	Key   []byte `json:"key"`
	Value []byte `json:"value,omitempty"`
	Found bool   `json:"found"`
}

// MutationResponse is returned after a committed PUT or DELETE is applied.
type MutationResponse struct {
	Success      bool   `json:"success"`
	AppliedIndex uint64 `json:"applied_index"`
}

// ErrorResponse is returned on HTTP 4xx/5xx responses.
// LeaderID is populated when a follower or LOR rejects a request and knows the
// current leader so clients/routers can redirect.
type ErrorResponse struct {
	Error    string `json:"error"`
	LeaderID uint64 `json:"leader_id,omitempty"`
}

// StatusResponse is the JSON response for GET /status.
type StatusResponse struct {
	NodeID             uint64 `json:"node_id"`
	Role               string `json:"role"`
	RaftState          string `json:"raft_state"`
	Term               uint64 `json:"term"`
	LeaderID           uint64 `json:"leader_id"`
	CommitIndex        uint64 `json:"commit_index"`
	RaftProcessedIndex uint64 `json:"raft_processed_index"`
	StateAppliedIndex  uint64 `json:"state_applied_index"`
	SnapshotIndex      uint64 `json:"snapshot_index"`
}
