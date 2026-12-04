package storage

import (
	"fmt"
	"os"
	"sync"

	"github.com/linxGnu/grocksdb"
)

const (
	defaultCFName  = "default"
	metadataCFName = "meta"
)

// RocksDBStorage implements Storage on top of an embedded RocksDB instance.
// User key-value pairs live in the "default" column family while consensus
// recovery metadata (applied index, snapshot boundary) lives in the "meta"
// column family so user keys can never collide with internal metadata.
type RocksDBStorage struct {
	mu     sync.RWMutex
	db     *grocksdb.DB
	cfData *grocksdb.ColumnFamilyHandle
	cfMeta *grocksdb.ColumnFamilyHandle
	opts   *grocksdb.Options
	cfOpts []*grocksdb.Options
	ro     *grocksdb.ReadOptions
	wo     *grocksdb.WriteOptions
	dir    string
	closed bool
}

// Open opens or creates a RocksDB database at cfg.Dir.
func Open(cfg Config) (*RocksDBStorage, error) {
	if cfg.Dir == "" {
		return nil, fmt.Errorf("%w: empty directory", ErrInvalidPath)
	}
	if !cfg.MustExist {
		if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
			return nil, fmt.Errorf("storage: create directory %q: %w", cfg.Dir, err)
		}
	}

	opts := grocksdb.NewDefaultOptions()
	opts.SetCreateIfMissing(!cfg.MustExist)
	opts.SetCreateIfMissingColumnFamilies(!cfg.MustExist)

	dataCFOpts := grocksdb.NewDefaultOptions()
	metaCFOpts := grocksdb.NewDefaultOptions()

	cfNames := []string{defaultCFName, metadataCFName}
	cfOpts := []*grocksdb.Options{dataCFOpts, metaCFOpts}

	db, handles, err := grocksdb.OpenDbColumnFamilies(opts, cfg.Dir, cfNames, cfOpts)
	if err != nil {
		opts.Destroy()
		dataCFOpts.Destroy()
		metaCFOpts.Destroy()
		return nil, fmt.Errorf("storage: open rocksdb at %q: %w", cfg.Dir, err)
	}
	if len(handles) != 2 {
		for _, h := range handles {
			h.Destroy()
		}
		db.Close()
		opts.Destroy()
		dataCFOpts.Destroy()
		metaCFOpts.Destroy()
		return nil, fmt.Errorf("storage: unexpected column family count %d", len(handles))
	}

	ro := grocksdb.NewDefaultReadOptions()
	wo := grocksdb.NewDefaultWriteOptions()
	// Retain RocksDB's internal WAL for crash recovery of memtable state.
	wo.DisableWAL(false)
	wo.SetSync(cfg.SyncWrites)

	return &RocksDBStorage{
		db:     db,
		cfData: handles[0],
		cfMeta: handles[1],
		opts:   opts,
		cfOpts: cfOpts,
		ro:     ro,
		wo:     wo,
		dir:    cfg.Dir,
	}, nil
}

// Dir returns the filesystem directory backing this database.
func (s *RocksDBStorage) Dir() string {
	return s.dir
}

// Get retrieves the value for key from the default column family.
// Returns ErrNotFound if the key does not exist.
func (s *RocksDBStorage) Get(key []byte) ([]byte, error) {
	if len(key) == 0 {
		return nil, fmt.Errorf("%w: empty key", ErrInvalidOperation)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}

	slice, err := s.db.GetCF(s.ro, s.cfData, key)
	if err != nil {
		return nil, fmt.Errorf("storage: get: %w", err)
	}
	defer slice.Free()

	if !slice.Exists() {
		return nil, ErrNotFound
	}
	data := slice.Data()
	out := make([]byte, len(data))
	copy(out, data)
	return out, nil
}

// Put inserts or updates key with value.
func (s *RocksDBStorage) Put(key, value []byte) error {
	if len(key) == 0 {
		return fmt.Errorf("%w: empty key", ErrInvalidOperation)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}

	if err := s.db.PutCF(s.wo, s.cfData, key, value); err != nil {
		return fmt.Errorf("storage: put: %w", err)
	}
	return nil
}

// Delete removes key if it exists. Deleting a non-existent key is a no-op.
func (s *RocksDBStorage) Delete(key []byte) error {
	if len(key) == 0 {
		return fmt.Errorf("%w: empty key", ErrInvalidOperation)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}

	if err := s.db.DeleteCF(s.wo, s.cfData, key); err != nil {
		return fmt.Errorf("storage: delete: %w", err)
	}
	return nil
}

// Close releases column family handles, options, and closes the RocksDB
// instance. Calling Close more than once is safe and returns nil.
func (s *RocksDBStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true

	if s.cfData != nil {
		s.cfData.Destroy()
		s.cfData = nil
	}
	if s.cfMeta != nil {
		s.cfMeta.Destroy()
		s.cfMeta = nil
	}
	if s.db != nil {
		s.db.Close()
		s.db = nil
	}
	if s.ro != nil {
		s.ro.Destroy()
		s.ro = nil
	}
	if s.wo != nil {
		s.wo.Destroy()
		s.wo = nil
	}
	for _, opt := range s.cfOpts {
		if opt != nil {
			opt.Destroy()
		}
	}
	s.cfOpts = nil
	if s.opts != nil {
		s.opts.Destroy()
		s.opts = nil
	}
	return nil
}
