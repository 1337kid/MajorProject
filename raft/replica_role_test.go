package raft

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	pb "go.etcd.io/raft/v3/raftpb"
)

func TestLORRemainsVoter(t *testing.T) {
	s := newTestMemoryStorage(withPeers(1, 2))
	cfg := newTestConfig(1, 5, 1, s)
	cfg.ReplicaRole = ReplicaRoleLOR
	r := newRaft(cfg)

	require.False(t, r.trk.Progress[1].IsLearner)
	require.Contains(t, r.trk.VoterNodes(), uint64(1))
	require.Equal(t, ReplicaRoleLOR, r.replicaRole)
}

func TestLORLeaderRejectsNormalProposal(t *testing.T) {
	r := newLORLeader(t)
	before := r.raftLog.lastIndex()

	err := r.Step(&pb.Message{
		From:    new(uint64(1)),
		To:      new(uint64(1)),
		Type:    pb.MsgProp.Enum(),
		Entries: []*pb.Entry{{Data: []byte("put")}},
	})

	require.ErrorIs(t, err, ErrLORCannotPropose)
	require.Equal(t, before, r.raftLog.lastIndex())
}

func TestLORLeaderAcceptsConfChangeProposal(t *testing.T) {
	r := newLORLeader(t)
	before := r.raftLog.lastIndex()
	cc := &pb.ConfChange{Type: pb.ConfChangeAddNode.Enum(), NodeId: new(uint64(2))}
	data, err := proto.Marshal(cc)
	require.NoError(t, err)

	err = r.Step(&pb.Message{
		From: new(uint64(1)),
		To:   new(uint64(1)),
		Type: pb.MsgProp.Enum(),
		Entries: []*pb.Entry{{
			Type: pb.EntryConfChange.Enum(),
			Data: data,
		}},
	})

	require.NoError(t, err)
	require.Greater(t, r.raftLog.lastIndex(), before)
}

func TestSERLeaderAcceptsNormalProposal(t *testing.T) {
	s := newTestMemoryStorage(withPeers(1))
	cfg := newTestConfig(1, 5, 1, s)
	cfg.ReplicaRole = ReplicaRoleSER
	r := newRaft(cfg)
	r.becomeCandidate()
	r.becomeLeader()
	before := r.raftLog.lastIndex()

	err := r.Step(&pb.Message{
		From:    new(uint64(1)),
		To:      new(uint64(1)),
		Type:    pb.MsgProp.Enum(),
		Entries: []*pb.Entry{{Data: []byte("put")}},
	})

	require.NoError(t, err)
	require.Greater(t, r.raftLog.lastIndex(), before)
}

func newLORLeader(t *testing.T) *raft {
	t.Helper()
	s := newTestMemoryStorage(withPeers(1))
	cfg := newTestConfig(1, 5, 1, s)
	cfg.ReplicaRole = ReplicaRoleLOR
	r := newRaft(cfg)
	r.becomeCandidate()
	r.becomeLeader()
	return r
}
