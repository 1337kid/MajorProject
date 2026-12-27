package node

import (
	"context"
	"time"

	"go.etcd.io/raft/v3"
)

// DefaultHandoffRetryInterval is the default delay between leadership transfer
// attempts when an LOR holds leadership.
const DefaultHandoffRetryInterval = 100 * time.Millisecond

// SelectSERLeaderCandidate chooses the best SER voter to receive leadership
// from an LOR leader. It selects the non-learner peer present in status.Progress
// with role ReplicaRoleSER that has the highest Match index, tie-breaking by
// lowest node ID.
func SelectSERLeaderCandidate(status raft.Status, roles *RoleMap) (uint64, bool) {
	if status.RaftState != raft.StateLeader || roles == nil {
		return 0, false
	}
	var (
		bestID    uint64
		bestMatch uint64
		found     bool
	)
	for id, pr := range status.Progress {
		if id == status.ID || pr.IsLearner {
			continue
		}
		role, ok := roles.Role(id)
		if !ok || role != raft.ReplicaRoleSER {
			continue
		}
		if !found || pr.Match > bestMatch || (pr.Match == bestMatch && id < bestID) {
			bestID = id
			bestMatch = pr.Match
			found = true
		}
	}
	return bestID, found
}

// LORHandoffOptions configures a LORHandoff watcher.
type LORHandoffOptions struct {
	Driver        *Driver
	Roles         *RoleMap
	RetryInterval time.Duration
	OnTransfer    func(from, to uint64)
}

// LORHandoff monitors a local LOR replica and immediately initiates Raft
// leadership transfer to the most up-to-date SER voter whenever the LOR
// becomes leader. While the LOR holds leadership, normal writes continue to be
// rejected by raft and Driver.Propose.
type LORHandoff struct {
	driver        *Driver
	roles         *RoleMap
	retryInterval time.Duration
	onTransfer    func(from, to uint64)
}

// NewLORHandoff creates a LORHandoff controller.
func NewLORHandoff(opt LORHandoffOptions) *LORHandoff {
	interval := opt.RetryInterval
	if interval <= 0 {
		interval = DefaultHandoffRetryInterval
	}
	return &LORHandoff{
		driver:        opt.Driver,
		roles:         opt.Roles,
		retryInterval: interval,
		onTransfer:    opt.OnTransfer,
	}
}

// Step inspects the driver's current status once. If the local node is a LOR
// currently holding leadership and a SER voter exists, it calls
// Driver.TransferLeadership and returns (targetID, true).
func (h *LORHandoff) Step(ctx context.Context) (uint64, bool) {
	if h == nil || h.driver == nil || h.driver.Role() != raft.ReplicaRoleLOR {
		return 0, false
	}
	status := h.driver.Status()
	target, ok := SelectSERLeaderCandidate(status, h.roles)
	if !ok {
		return 0, false
	}
	h.driver.TransferLeadership(ctx, status.ID, target)
	if h.onTransfer != nil {
		h.onTransfer(status.ID, target)
	}
	return target, true
}

// Run periodically calls Step until ctx is canceled. If the local node is an
// SER, Run returns nil immediately.
func (h *LORHandoff) Run(ctx context.Context) error {
	if h == nil || h.driver == nil || h.driver.Role() != raft.ReplicaRoleLOR {
		return nil
	}
	ticker := time.NewTicker(h.retryInterval)
	defer ticker.Stop()

	for {
		h.Step(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}
