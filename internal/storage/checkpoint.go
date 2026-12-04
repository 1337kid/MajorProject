package storage

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const checkpointMetaFile = "snapshot_meta.json"

// CreateCheckpoint creates a consistent RocksDB checkpoint at dir and records
// meta (the corresponding Raft log index and term) both in the database's
// metadata column family and in a companion snapshot_meta.json file inside dir.
// If meta.Index is 0, the current persisted AppliedIndex is used.
// The destination directory must not already exist (RocksDB requirement).
func (s *RocksDBStorage) CreateCheckpoint(dir string, meta SnapshotMetadata) error {
	if dir == "" {
		return fmt.Errorf("%w: empty checkpoint directory", ErrInvalidPath)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}

	if meta.Index == 0 {
		applied, err := s.readAppliedIndexLocked()
		if err != nil {
			return err
		}
		meta.Index = applied
	}
	if err := s.writeSnapshotMetaLocked(meta); err != nil {
		return err
	}

	if parent := filepath.Dir(dir); parent != "" && parent != "." {
		if err := os.MkdirAll(parent, 0o755); err != nil {
			return fmt.Errorf("storage: create checkpoint parent %q: %w", parent, err)
		}
	}

	cp, err := s.db.NewCheckpoint()
	if err != nil {
		return fmt.Errorf("storage: new checkpoint: %w", err)
	}
	defer cp.Destroy()

	// logSizeForFlush=0 forces RocksDB to flush memtables before hard-linking.
	if err := cp.CreateCheckpoint(dir, 0); err != nil {
		return fmt.Errorf("storage: create checkpoint at %q: %w", dir, err)
	}

	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("storage: marshal checkpoint metadata: %w", err)
	}
	if err := os.WriteFile(filepath.Join(dir, checkpointMetaFile), metaBytes, 0o644); err != nil {
		return fmt.Errorf("storage: write checkpoint metadata file: %w", err)
	}
	return nil
}

// ReadCheckpointMeta reads the snapshot metadata from a checkpoint directory
// without opening the full RocksDB instance.
func ReadCheckpointMeta(checkpointDir string) (SnapshotMetadata, error) {
	if checkpointDir == "" {
		return SnapshotMetadata{}, fmt.Errorf("%w: empty checkpoint directory", ErrInvalidPath)
	}
	data, err := os.ReadFile(filepath.Join(checkpointDir, checkpointMetaFile))
	if err != nil {
		return SnapshotMetadata{}, fmt.Errorf("storage: read checkpoint metadata: %w", err)
	}
	var meta SnapshotMetadata
	if err := json.Unmarshal(data, &meta); err != nil {
		return SnapshotMetadata{}, fmt.Errorf("storage: decode checkpoint metadata: %w", err)
	}
	return meta, nil
}

// RestoreFromCheckpoint restores a RocksDB database from checkpointDir into
// targetDir. The database at targetDir must be closed before calling this
// function. Restoration stages the copy in a temporary sibling directory and
// swaps it into place to avoid leaving a half-copied database on failure.
func RestoreFromCheckpoint(checkpointDir, targetDir string) error {
	if checkpointDir == "" || targetDir == "" {
		return fmt.Errorf("%w: checkpoint and target directories must be non-empty", ErrInvalidPath)
	}
	info, err := os.Stat(checkpointDir)
	if err != nil {
		return fmt.Errorf("storage: stat checkpoint %q: %w", checkpointDir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: checkpoint %q is not a directory", ErrInvalidPath, checkpointDir)
	}

	parent := filepath.Dir(targetDir)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return fmt.Errorf("storage: create target parent %q: %w", parent, err)
	}

	stageDir, err := os.MkdirTemp(parent, ".restore-*")
	if err != nil {
		return fmt.Errorf("storage: create staging directory: %w", err)
	}
	cleanupStage := true
	defer func() {
		if cleanupStage {
			_ = os.RemoveAll(stageDir)
		}
	}()

	if err := copyDirContents(checkpointDir, stageDir); err != nil {
		return fmt.Errorf("storage: copy checkpoint to staging: %w", err)
	}

	if err := os.RemoveAll(targetDir); err != nil {
		return fmt.Errorf("storage: clear target directory %q: %w", targetDir, err)
	}
	if err := os.Rename(stageDir, targetDir); err != nil {
		return fmt.Errorf("storage: activate restored database at %q: %w", targetDir, err)
	}
	cleanupStage = false
	return nil
}

func copyDirContents(src, dst string) error {
	entries, err := os.ReadDir(src)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		srcPath := filepath.Join(src, entry.Name())
		dstPath := filepath.Join(dst, entry.Name())
		if entry.IsDir() {
			if err := os.MkdirAll(dstPath, 0o755); err != nil {
				return err
			}
			if err := copyDirContents(srcPath, dstPath); err != nil {
				return err
			}
			continue
		}
		if err := copyFile(srcPath, dstPath); err != nil {
			return err
		}
	}
	return nil
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	info, err := in.Stat()
	if err != nil {
		return err
	}

	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode())
	if err != nil {
		return err
	}
	defer out.Close()

	if _, err := io.Copy(out, in); err != nil {
		return err
	}
	return out.Sync()
}
