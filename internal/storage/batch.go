package storage

import (
	"encoding/binary"
	"encoding/json"
	"fmt"

	"github.com/linxGnu/grocksdb"
)

// WriteBatch atomically applies a sequence of PUT and DELETE operations to the
// key-value store without modifying applied-index metadata.
func (s *RocksDBStorage) WriteBatch(ops []Operation) error {
	if len(ops) == 0 {
		s.mu.RLock()
		closed := s.closed
		s.mu.RUnlock()
		if closed {
			return ErrClosed
		}
		return nil
	}
	for _, op := range ops {
		if err := validateOperation(op); err != nil {
			return err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}

	wb := grocksdb.NewWriteBatch()
	defer wb.Destroy()

	applyOpsToBatch(wb, s.cfData, ops)
	if err := s.db.Write(s.wo, wb); err != nil {
		return fmt.Errorf("storage: write batch: %w", err)
	}
	return nil
}

// ApplyBatch atomically applies ops and advances the persisted applied_index
// to appliedIndex in a single RocksDB WriteBatch. It rejects appliedIndex
// values that are zero or not strictly greater than the current applied index.
func (s *RocksDBStorage) ApplyBatch(ops []Operation, appliedIndex uint64) error {
	_, _, err := s.ApplyBatchWithSession(ops, appliedIndex, 0, 0)
	return err
}

// ApplyBatchWithSession atomically advances applied_index and, when clientID
// and sequenceNum are both non-zero, enforces at-most-once execution per
// client_id. Duplicate or stale sequence numbers skip ops while still advancing
// applied_index so recovery will not replay the log entry.
func (s *RocksDBStorage) ApplyBatchWithSession(ops []Operation, appliedIndex, clientID, sequenceNum uint64) (ClientSession, ClientSessionStatus, error) {
	if appliedIndex == 0 {
		return ClientSession{}, 0, fmt.Errorf("%w: index must be > 0", ErrInvalidAppliedIndex)
	}
	if (clientID == 0) != (sequenceNum == 0) {
		return ClientSession{}, 0, fmt.Errorf("%w: clientID and sequenceNum must both be set or both zero", ErrInvalidClientSession)
	}
	for _, op := range ops {
		if err := validateOperation(op); err != nil {
			return ClientSession{}, 0, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ClientSession{}, 0, ErrClosed
	}

	current, err := s.readAppliedIndexLocked()
	if err != nil {
		return ClientSession{}, 0, err
	}
	if appliedIndex <= current {
		return ClientSession{}, 0, fmt.Errorf("%w: got %d, current is %d", ErrInvalidAppliedIndex, appliedIndex, current)
	}

	status := SessionNew
	var resultSession ClientSession

	if clientID != 0 {
		existing, found, err := s.readClientSessionLocked(clientID)
		if err != nil {
			return ClientSession{}, 0, err
		}
		if found {
			if sequenceNum == existing.LastSeq {
				status = SessionDuplicate
				resultSession = existing
			} else if sequenceNum < existing.LastSeq {
				status = SessionStale
				resultSession = existing
			}
		}
	}

	wb := grocksdb.NewWriteBatch()
	defer wb.Destroy()

	if status == SessionNew {
		applyOpsToBatch(wb, s.cfData, ops)
		if clientID != 0 {
			resultSession = ClientSession{
				LastSeq:      sequenceNum,
				AppliedIndex: appliedIndex,
			}
			encoded, err := json.Marshal(resultSession)
			if err != nil {
				return ClientSession{}, 0, fmt.Errorf("storage: encode client session: %w", err)
			}
			wb.PutCF(s.cfMeta, clientSessionKey(clientID), encoded)
		}
	}

	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], appliedIndex)
	wb.PutCF(s.cfMeta, appliedIndexKey, buf[:])

	if err := s.db.Write(s.wo, wb); err != nil {
		return ClientSession{}, 0, fmt.Errorf("storage: apply batch at index %d: %w", appliedIndex, err)
	}
	return resultSession, status, nil
}

func applyOpsToBatch(wb *grocksdb.WriteBatch, cf *grocksdb.ColumnFamilyHandle, ops []Operation) {
	for _, op := range ops {
		switch op.Type {
		case OpPut:
			wb.PutCF(cf, op.Key, op.Value)
		case OpDelete:
			wb.DeleteCF(cf, op.Key)
		}
	}
}
