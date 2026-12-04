package storage

import (
	"encoding/json"
	"fmt"
)

// OpType identifies a state-machine key-value mutation.
type OpType uint8

const (
	// OpPut inserts or overwrites a key-value pair.
	OpPut OpType = iota + 1
	// OpDelete removes a key-value pair if present.
	OpDelete
)

// String returns the human-readable name of the operation type.
func (t OpType) String() string {
	switch t {
	case OpPut:
		return "PUT"
	case OpDelete:
		return "DELETE"
	default:
		return fmt.Sprintf("UNKNOWN(%d)", t)
	}
}

// Operation represents a single key-value mutation in a batch.
type Operation struct {
	Type  OpType `json:"type"`
	Key   []byte `json:"key"`
	Value []byte `json:"value,omitempty"`
}

// PutOp constructs a PUT operation.
func PutOp(key, value []byte) Operation {
	return Operation{
		Type:  OpPut,
		Key:   key,
		Value: value,
	}
}

// DeleteOp constructs a DELETE operation.
func DeleteOp(key []byte) Operation {
	return Operation{
		Type: OpDelete,
		Key:  key,
	}
}

func validateOperation(op Operation) error {
	if len(op.Key) == 0 {
		return fmt.Errorf("%w: empty key", ErrInvalidOperation)
	}
	switch op.Type {
	case OpPut, OpDelete:
		return nil
	default:
		return fmt.Errorf("%w: unsupported type %v", ErrInvalidOperation, op.Type)
	}
}

// CommittedEntry is a consensus-agnostic representation of a committed log
// entry handed by the SER state machine to the storage applier.
type CommittedEntry struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// EntryDecoder decodes a committed entry payload into storage operations.
type EntryDecoder interface {
	Decode(data []byte) ([]Operation, error)
}

// JSONEntryDecoder encodes and decodes a slice of Operation values as JSON.
type JSONEntryDecoder struct{}

// Encode serializes operations into JSON bytes for a log entry payload.
func (JSONEntryDecoder) Encode(ops []Operation) ([]byte, error) {
	for _, op := range ops {
		if err := validateOperation(op); err != nil {
			return nil, err
		}
	}
	return json.Marshal(ops)
}

// Decode deserializes a JSON-encoded log entry payload into operations.
// An empty payload decodes to no operations (e.g., for NOOP entries).
func (JSONEntryDecoder) Decode(data []byte) ([]Operation, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var ops []Operation
	if err := json.Unmarshal(data, &ops); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidOperation, err)
	}
	for _, op := range ops {
		if err := validateOperation(op); err != nil {
			return nil, err
		}
	}
	return ops, nil
}

// StateMachineApplier connects decoded committed entries to Storage while
// enforcing monotonic applied-index progression for crash recovery.
type StateMachineApplier struct {
	store   Storage
	decoder EntryDecoder
}

// NewStateMachineApplier creates a StateMachineApplier backed by store and decoder.
func NewStateMachineApplier(store Storage, decoder EntryDecoder) (*StateMachineApplier, error) {
	if store == nil {
		return nil, fmt.Errorf("%w: nil storage", ErrInvalidOperation)
	}
	if decoder == nil {
		return nil, fmt.Errorf("%w: nil decoder", ErrInvalidOperation)
	}
	return &StateMachineApplier{
		store:   store,
		decoder: decoder,
	}, nil
}

// ApplyEntries decodes and atomically applies committed entries whose index is
// greater than the persisted applied index. Entries already applied (index <=
// AppliedIndex) are skipped to prevent duplicate application after a crash.
func (a *StateMachineApplier) ApplyEntries(entries []CommittedEntry) error {
	applied, err := a.store.AppliedIndex()
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Index <= applied {
			continue
		}
		ops, err := a.decoder.Decode(entry.Data)
		if err != nil {
			return err
		}
		if err := a.store.ApplyBatch(ops, entry.Index); err != nil {
			return err
		}
		applied = entry.Index
	}
	return nil
}
