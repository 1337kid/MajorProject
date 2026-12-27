package protocol_test

import (
	"testing"

	"github.com/1337kid/MajorProject/internal/protocol"
	"github.com/stretchr/testify/require"
)

func TestCommandRoundTrip(t *testing.T) {
	tests := []struct {
		name string
		cmd  protocol.Command
	}{
		{
			name: "put binary key and value",
			cmd:  protocol.NewPutCommand([]byte{0x00, 0x01, 'k'}, []byte{0xff, 'v'}, 42, 7),
		},
		{
			name: "put empty value",
			cmd:  protocol.NewPutCommand([]byte("empty"), []byte{}, 1, 2),
		},
		{
			name: "delete",
			cmd:  protocol.NewDeleteCommand([]byte("user:1"), 9, 3),
		},
		{
			name: "split",
			cmd:  protocol.NewSplitCommand([]byte("m")),
		},
		{
			name: "noop",
			cmd:  protocol.NewNoopCommand(),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := protocol.EncodeCommand(tc.cmd)
			require.NoError(t, err)

			decoded, err := protocol.DecodeCommand(encoded)
			require.NoError(t, err)
			require.Equal(t, tc.cmd, decoded)
		})
	}
}

func TestDecodeEmptyPayloadReturnsNoop(t *testing.T) {
	cmd, err := protocol.DecodeCommand(nil)
	require.NoError(t, err)
	require.Equal(t, protocol.EntryNoop, cmd.EntryType)
}

func TestInvalidCommandsRejected(t *testing.T) {
	invalid := []protocol.Command{
		{},
		{EntryType: protocol.EntryNormalOp, OpType: protocol.OpPut},
		{EntryType: protocol.EntryNormalOp, Key: []byte("k"), OpType: protocol.OpType("INVALID")},
		{EntryType: protocol.EntrySplitOp},
		{EntryType: protocol.EntryType("UNKNOWN")},
	}

	for _, cmd := range invalid {
		_, err := protocol.EncodeCommand(cmd)
		require.ErrorIs(t, err, protocol.ErrInvalidCommand)
	}

	_, err := protocol.DecodeCommand([]byte("{not-json"))
	require.ErrorIs(t, err, protocol.ErrInvalidCommand)
}
