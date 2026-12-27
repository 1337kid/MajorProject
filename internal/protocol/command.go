// Package protocol defines the shared JSON command format stored in Raft log
// entries and the HTTP/JSON request/response contract between clients and nodes.
package protocol

import (
	"encoding/json"
	"errors"
	"fmt"
)

// ErrInvalidCommand is returned when a Command fails validation or decoding.
var ErrInvalidCommand = errors.New("protocol: invalid command")

// EntryType identifies the kind of Raft log entry payload (SDD §4.5.2).
type EntryType string

const (
	EntryNormalOp     EntryType = "NORMAL_OP"
	EntrySplitOp      EntryType = "SPLIT_OP"
	EntryConfigChange EntryType = "CONFIG_CHANGE"
	EntryNoop         EntryType = "NOOP"
)

// OpType identifies a client key-value operation inside a NORMAL_OP entry.
type OpType string

const (
	OpPut    OpType = "PUT"
	OpDelete OpType = "DELETE"
)

// Command is the JSON payload carried in raftpb.Entry.Data.
// Keys and values are []byte so JSON base64-encodes arbitrary binary data safely.
type Command struct {
	EntryType   EntryType `json:"entry_type"`
	OpType      OpType    `json:"op_type,omitempty"`
	Key         []byte    `json:"key,omitempty"`
	Value       []byte    `json:"value"`
	ClientID    uint64    `json:"client_id,omitempty"`
	SequenceNum uint64    `json:"sequence_num,omitempty"`
	SplitKey    []byte    `json:"split_key,omitempty"`
}

// NewPutCommand constructs a NORMAL_OP PUT command.
func NewPutCommand(key, value []byte, clientID, seqNum uint64) Command {
	return Command{
		EntryType:   EntryNormalOp,
		OpType:      OpPut,
		Key:         key,
		Value:       value,
		ClientID:    clientID,
		SequenceNum: seqNum,
	}
}

// NewDeleteCommand constructs a NORMAL_OP DELETE command.
func NewDeleteCommand(key []byte, clientID, seqNum uint64) Command {
	return Command{
		EntryType:   EntryNormalOp,
		OpType:      OpDelete,
		Key:         key,
		ClientID:    clientID,
		SequenceNum: seqNum,
	}
}

// NewSplitCommand constructs a SPLIT_OP command marking a shard split boundary.
func NewSplitCommand(splitKey []byte) Command {
	return Command{
		EntryType: EntrySplitOp,
		SplitKey:  splitKey,
	}
}

// NewNoopCommand constructs a NOOP command.
func NewNoopCommand() Command {
	return Command{EntryType: EntryNoop}
}

// Validate checks that required fields are present for the command's EntryType.
func (c Command) Validate() error {
	switch c.EntryType {
	case EntryNormalOp:
		if len(c.Key) == 0 {
			return fmt.Errorf("%w: NORMAL_OP requires non-empty key", ErrInvalidCommand)
		}
		if c.OpType != OpPut && c.OpType != OpDelete {
			return fmt.Errorf("%w: unsupported op_type %q", ErrInvalidCommand, c.OpType)
		}
		return nil
	case EntrySplitOp:
		if len(c.SplitKey) == 0 {
			return fmt.Errorf("%w: SPLIT_OP requires non-empty split_key", ErrInvalidCommand)
		}
		return nil
	case EntryConfigChange, EntryNoop:
		return nil
	default:
		return fmt.Errorf("%w: unsupported entry_type %q", ErrInvalidCommand, c.EntryType)
	}
}

// EncodeCommand validates and JSON-encodes cmd for proposal into Raft.
func EncodeCommand(cmd Command) ([]byte, error) {
	if err := cmd.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(cmd)
}

// DecodeCommand JSON-decodes and validates a Raft entry payload.
// An empty payload decodes as a NOOP command.
func DecodeCommand(data []byte) (Command, error) {
	if len(data) == 0 {
		return NewNoopCommand(), nil
	}
	var cmd Command
	if err := json.Unmarshal(data, &cmd); err != nil {
		return Command{}, fmt.Errorf("%w: %v", ErrInvalidCommand, err)
	}
	if err := cmd.Validate(); err != nil {
		return Command{}, err
	}
	return cmd, nil
}
