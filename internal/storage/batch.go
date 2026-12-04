package storage

import (
	"encoding/binary"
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
	if appliedIndex == 0 {
		return fmt.Errorf("%w: index must be > 0", ErrInvalidAppliedIndex)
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

	current, err := s.readAppliedIndexLocked()
	if err != nil {
		return err
	}
	if appliedIndex <= current {
		return fmt.Errorf("%w: got %d, current is %d", ErrInvalidAppliedIndex, appliedIndex, current)
	}

	wb := grocksdb.NewWriteBatch()
	defer wb.Destroy()

	applyOpsToBatch(wb, s.cfData, ops)

	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], appliedIndex)
	wb.PutCF(s.cfMeta, appliedIndexKey, buf[:])

	if err := s.db.Write(s.wo, wb); err != nil {
		return fmt.Errorf("storage: apply batch at index %d: %w", appliedIndex, err)
	}
	return nil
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
