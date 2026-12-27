package node

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sync"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// ErrInvalidRole is returned when a replica role string is not "ser" or "lor".
var ErrInvalidRole = errors.New("node: invalid replica role")

// ConfChangeRoleContext is the JSON payload stored in ConfChange.Context and
// ConfChangeV2.Context to propagate a member's ALO-Consensus replica role.
type ConfChangeRoleContext struct {
	Role string `json:"role"`
}

// FormatReplicaRole returns the lowercase string form of role ("ser" or "lor").
func FormatReplicaRole(role raft.ReplicaRole) (string, error) {
	switch role {
	case raft.ReplicaRoleSER:
		return "ser", nil
	case raft.ReplicaRoleLOR:
		return "lor", nil
	default:
		return "", fmt.Errorf("%w: %d", ErrInvalidRole, role)
	}
}

// ParseReplicaRole parses "ser" or "lor" into a raft.ReplicaRole.
func ParseReplicaRole(s string) (raft.ReplicaRole, error) {
	switch s {
	case "ser":
		return raft.ReplicaRoleSER, nil
	case "lor":
		return raft.ReplicaRoleLOR, nil
	default:
		return 0, fmt.Errorf("%w: %q", ErrInvalidRole, s)
	}
}

// EncodeConfChangeRole encodes role for storage in ConfChange.Context.
func EncodeConfChangeRole(role raft.ReplicaRole) ([]byte, error) {
	name, err := FormatReplicaRole(role)
	if err != nil {
		return nil, err
	}
	return json.Marshal(ConfChangeRoleContext{Role: name})
}

// DecodeConfChangeRole decodes a replica role from ConfChange.Context.
// If ctx is empty, ok is false and err is nil.
func DecodeConfChangeRole(ctx []byte) (role raft.ReplicaRole, ok bool, err error) {
	if len(ctx) == 0 {
		return 0, false, nil
	}
	var payload ConfChangeRoleContext
	if err := json.Unmarshal(ctx, &payload); err != nil {
		return 0, false, fmt.Errorf("node: decode conf change role context: %w", err)
	}
	if payload.Role == "" {
		return 0, false, nil
	}
	role, err = ParseReplicaRole(payload.Role)
	if err != nil {
		return 0, false, err
	}
	return role, true, nil
}

// NewAddVoterConfChange builds a ConfChange that adds nodeID as a normal voter
// (never a learner) with its ALO-Consensus role encoded in Context.
func NewAddVoterConfChange(nodeID uint64, role raft.ReplicaRole) (*pb.ConfChange, error) {
	if nodeID == 0 {
		return nil, errors.New("node: nodeID must be non-zero")
	}
	ctx, err := EncodeConfChangeRole(role)
	if err != nil {
		return nil, err
	}
	return &pb.ConfChange{
		Type:    pb.ConfChangeAddNode.Enum(),
		NodeId:  &nodeID,
		Context: ctx,
	}, nil
}

// NewRemoveVoterConfChange builds a ConfChange that removes nodeID from voters.
func NewRemoveVoterConfChange(nodeID uint64) *pb.ConfChange {
	return &pb.ConfChange{
		Type:   pb.ConfChangeRemoveNode.Enum(),
		NodeId: &nodeID,
	}
}

// RoleMap tracks the ALO-Consensus ReplicaRole (SER or LOR) for each node ID
// in a shard's consensus group. It is safe for concurrent use.
type RoleMap struct {
	mu    sync.RWMutex
	roles map[uint64]raft.ReplicaRole
}

// NewRoleMap creates a RoleMap seeded with a copy of initial.
func NewRoleMap(initial map[uint64]raft.ReplicaRole) *RoleMap {
	rm := &RoleMap{
		roles: make(map[uint64]raft.ReplicaRole, len(initial)),
	}
	maps.Copy(rm.roles, initial)
	return rm
}

// Role returns the recorded role for nodeID and whether it is present.
func (rm *RoleMap) Role(nodeID uint64) (raft.ReplicaRole, bool) {
	rm.mu.RLock()
	defer rm.mu.RUnlock()
	role, ok := rm.roles[nodeID]
	return role, ok
}

// Set records role for nodeID.
func (rm *RoleMap) Set(nodeID uint64, role raft.ReplicaRole) {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	rm.roles[nodeID] = role
}

// Delete removes nodeID from the role map.
func (rm *RoleMap) Delete(nodeID uint64) {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	delete(rm.roles, nodeID)
}

// Snapshot returns a copy of the current nodeID -> ReplicaRole map.
func (rm *RoleMap) Snapshot() map[uint64]raft.ReplicaRole {
	rm.mu.RLock()
	defer rm.mu.RUnlock()
	out := make(map[uint64]raft.ReplicaRole, len(rm.roles))
	maps.Copy(out, rm.roles)
	return out
}

// ApplyConfChangeToRoles updates rm according to a committed ConfChange.
// Only normal voter additions/removals carry SER/LOR roles; learners are ignored
// so an LOR can never be modeled as a learner.
func ApplyConfChangeToRoles(rm *RoleMap, cc *pb.ConfChange) error {
	if rm == nil || cc == nil || cc.GetNodeId() == 0 {
		return nil
	}
	switch cc.GetType() {
	case pb.ConfChangeAddNode:
		role, ok, err := DecodeConfChangeRole(cc.GetContext())
		if err != nil {
			return err
		}
		if ok {
			rm.Set(cc.GetNodeId(), role)
		}
	case pb.ConfChangeRemoveNode:
		rm.Delete(cc.GetNodeId())
	}
	return nil
}

// ApplyConfChangeV2ToRoles updates rm according to a committed ConfChangeV2.
// If Context encodes a role and there is a single AddNode change, that role is
// associated with the added node.
func ApplyConfChangeV2ToRoles(rm *RoleMap, cc *pb.ConfChangeV2) error {
	if rm == nil || cc == nil {
		return nil
	}
	changes := cc.GetChanges()
	role, hasRole, err := DecodeConfChangeRole(cc.GetContext())
	if err != nil {
		return err
	}
	for _, ch := range changes {
		if ch.GetNodeId() == 0 {
			continue
		}
		switch ch.GetType() {
		case pb.ConfChangeAddNode:
			if hasRole && len(changes) == 1 {
				rm.Set(ch.GetNodeId(), role)
			}
		case pb.ConfChangeRemoveNode:
			rm.Delete(ch.GetNodeId())
		}
	}
	return nil
}
