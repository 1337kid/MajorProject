package storage

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
)

var (
	appliedIndexKey     = []byte("applied_index")
	snapshotMetaKey     = []byte("snapshot_meta")
	clientSessionPrefix = []byte("client_session/")
)

// AppliedIndex returns the highest Raft log index atomically persisted by
// ApplyBatch (or restored from a checkpoint). Returns 0 if no entries have
// been applied yet.
func (s *RocksDBStorage) AppliedIndex() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return 0, ErrClosed
	}
	return s.readAppliedIndexLocked()
}

func (s *RocksDBStorage) readAppliedIndexLocked() (uint64, error) {
	slice, err := s.db.GetCF(s.ro, s.cfMeta, appliedIndexKey)
	if err != nil {
		return 0, fmt.Errorf("storage: read applied index: %w", err)
	}
	defer slice.Free()

	if !slice.Exists() {
		return 0, nil
	}
	data := slice.Data()
	if len(data) != 8 {
		return 0, fmt.Errorf("storage: corrupt applied index length %d", len(data))
	}
	return binary.BigEndian.Uint64(data), nil
}

// SnapshotMeta returns the Raft index and term metadata associated with the
// latest checkpoint or restored snapshot. Returns a zero SnapshotMetadata if
// none has been recorded.
func (s *RocksDBStorage) SnapshotMeta() (SnapshotMetadata, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return SnapshotMetadata{}, ErrClosed
	}
	return s.readSnapshotMetaLocked()
}

func (s *RocksDBStorage) readSnapshotMetaLocked() (SnapshotMetadata, error) {
	slice, err := s.db.GetCF(s.ro, s.cfMeta, snapshotMetaKey)
	if err != nil {
		return SnapshotMetadata{}, fmt.Errorf("storage: read snapshot metadata: %w", err)
	}
	defer slice.Free()

	if !slice.Exists() {
		return SnapshotMetadata{}, nil
	}
	var meta SnapshotMetadata
	if err := json.Unmarshal(slice.Data(), &meta); err != nil {
		return SnapshotMetadata{}, fmt.Errorf("storage: decode snapshot metadata: %w", err)
	}
	return meta, nil
}

func (s *RocksDBStorage) writeSnapshotMetaLocked(meta SnapshotMetadata) error {
	encoded, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("storage: encode snapshot metadata: %w", err)
	}
	if err := s.db.PutCF(s.wo, s.cfMeta, snapshotMetaKey, encoded); err != nil {
		return fmt.Errorf("storage: write snapshot metadata: %w", err)
	}
	return nil
}

// ClientSession returns the persisted dedup session for clientID, if one exists.
func (s *RocksDBStorage) ClientSession(clientID uint64) (ClientSession, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ClientSession{}, false, ErrClosed
	}
	if clientID == 0 {
		return ClientSession{}, false, nil
	}
	return s.readClientSessionLocked(clientID)
}

func clientSessionKey(clientID uint64) []byte {
	key := make([]byte, len(clientSessionPrefix)+8)
	copy(key, clientSessionPrefix)
	binary.BigEndian.PutUint64(key[len(clientSessionPrefix):], clientID)
	return key
}

func (s *RocksDBStorage) readClientSessionLocked(clientID uint64) (ClientSession, bool, error) {
	slice, err := s.db.GetCF(s.ro, s.cfMeta, clientSessionKey(clientID))
	if err != nil {
		return ClientSession{}, false, fmt.Errorf("storage: read client session: %w", err)
	}
	defer slice.Free()

	if !slice.Exists() {
		return ClientSession{}, false, nil
	}
	var session ClientSession
	if err := json.Unmarshal(slice.Data(), &session); err != nil {
		return ClientSession{}, false, fmt.Errorf("storage: decode client session: %w", err)
	}
	return session, true, nil
}
