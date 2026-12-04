package transport

import (
	"bytes"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestCodecRoundTripVariousMessageTypes(t *testing.T) {
	messages := []*pb.Message{
		{
			Type:    pb.MsgApp.Enum(),
			From:    new(uint64(1)),
			To:      new(uint64(2)),
			Term:    new(uint64(4)),
			LogTerm: new(uint64(3)),
			Index:   new(uint64(10)),
			Commit:  new(uint64(9)),
			Entries: []*pb.Entry{
				{
					Term:  new(uint64(4)),
					Index: new(uint64(11)),
					Type:  pb.EntryNormal.Enum(),
					Data:  []byte(`[{"type":1,"key":"aGVsbG8=","value":"d29ybGQ="}]`),
				},
				{
					Term:  new(uint64(4)),
					Index: new(uint64(12)),
					Type:  pb.EntryConfChange.Enum(),
					Data:  []byte("conf-bytes"),
				},
			},
		},
		{
			Type:       pb.MsgAppResp.Enum(),
			From:       new(uint64(2)),
			To:         new(uint64(1)),
			Term:       new(uint64(4)),
			Index:      new(uint64(10)),
			Reject:     new(true),
			RejectHint: new(uint64(8)),
		},
		{
			Type:    pb.MsgVote.Enum(),
			From:    new(uint64(3)),
			To:      new(uint64(1)),
			Term:    new(uint64(5)),
			LogTerm: new(uint64(4)),
			Index:   new(uint64(12)),
		},
		{
			Type:    pb.MsgHeartbeat.Enum(),
			From:    new(uint64(1)),
			To:      new(uint64(3)),
			Term:    new(uint64(5)),
			Commit:  new(uint64(12)),
			Context: []byte("read-ctx"),
		},
		{
			Type: pb.MsgSnap.Enum(),
			From: new(uint64(1)),
			To:   new(uint64(4)),
			Term: new(uint64(5)),
			Snapshot: &pb.Snapshot{
				Data: []byte("snapshot-payload"),
				Metadata: &pb.SnapshotMetadata{
					Index: new(uint64(100)),
					Term:  new(uint64(5)),
					ConfState: &pb.ConfState{
						Voters: []uint64{1, 2, 3, 4, 5},
					},
				},
			},
		},
	}

	for _, want := range messages {
		var buf bytes.Buffer
		require.NoError(t, EncodeMessage(&buf, want, 0))

		got, err := DecodeMessage(&buf, 0)
		require.NoError(t, err)
		require.True(t, proto.Equal(want, got), "message mismatch for type %v", want.GetType())
	}
}

func TestCodecMultipleFramesOnStream(t *testing.T) {
	var buf bytes.Buffer
	m1 := &pb.Message{Type: pb.MsgHeartbeat.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(uint64(1))}
	m2 := &pb.Message{Type: pb.MsgHeartbeatResp.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(uint64(1))}

	require.NoError(t, EncodeMessage(&buf, m1, 0))
	require.NoError(t, EncodeMessage(&buf, m2, 0))

	got1, err := DecodeMessage(&buf, 0)
	require.NoError(t, err)
	require.True(t, proto.Equal(m1, got1))

	got2, err := DecodeMessage(&buf, 0)
	require.NoError(t, err)
	require.True(t, proto.Equal(m2, got2))

	_, err = DecodeMessage(&buf, 0)
	require.ErrorIs(t, err, io.EOF)
}

func TestCodecRejectsNilAndOversizedMessages(t *testing.T) {
	var buf bytes.Buffer
	require.ErrorIs(t, EncodeMessage(&buf, nil, 0), ErrNilMessage)

	large := &pb.Message{
		Type:    pb.MsgApp.Enum(),
		From:    new(uint64(1)),
		To:      new(uint64(2)),
		Context: bytes.Repeat([]byte("x"), 256),
	}
	require.ErrorIs(t, EncodeMessage(&buf, large, 64), ErrMessageTooLarge)

	frame, err := MarshalFrame(large, 1024)
	require.NoError(t, err)
	_, err = DecodeMessage(bytes.NewReader(frame), 64)
	require.ErrorIs(t, err, ErrMessageTooLarge)
}

func TestCodecDetectsCorruptionAndMalformedFrames(t *testing.T) {
	msg := &pb.Message{
		Type: pb.MsgVote.Enum(),
		From: new(uint64(1)),
		To:   new(uint64(2)),
		Term: new(uint64(7)),
	}
	validFrame, err := MarshalFrame(msg, 0)
	require.NoError(t, err)

	t.Run("bad magic", func(t *testing.T) {
		bad := append([]byte(nil), validFrame...)
		bad[0] = 'X'
		_, err := DecodeMessage(bytes.NewReader(bad), 0)
		require.ErrorIs(t, err, ErrInvalidFrame)
	})

	t.Run("bad version", func(t *testing.T) {
		bad := append([]byte(nil), validFrame...)
		bad[2] = 99
		_, err := DecodeMessage(bytes.NewReader(bad), 0)
		require.ErrorIs(t, err, ErrInvalidFrame)
	})

	t.Run("unknown frame type", func(t *testing.T) {
		bad := append([]byte(nil), validFrame...)
		bad[3] = 42
		_, err := DecodeMessage(bytes.NewReader(bad), 0)
		require.ErrorIs(t, err, ErrInvalidFrame)
	})

	t.Run("crc mismatch on payload bit flip", func(t *testing.T) {
		bad := append([]byte(nil), validFrame...)
		bad[frameHeaderSize] ^= 0xff
		_, err := DecodeMessage(bytes.NewReader(bad), 0)
		require.ErrorIs(t, err, ErrInvalidFrame)
	})

	t.Run("truncated header", func(t *testing.T) {
		_, err := DecodeMessage(bytes.NewReader(validFrame[:3]), 0)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})

	t.Run("truncated body", func(t *testing.T) {
		_, err := DecodeMessage(bytes.NewReader(validFrame[:len(validFrame)-2]), 0)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})
}
