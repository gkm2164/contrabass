package storage

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// Meta stores persistent Raft state (survives crash).
type Meta struct {
	CurrentTerm uint64  `json:"current_term"`
	VotedFor    *uint32 `json:"voted_for"`
}

// MetaStore persists Raft metadata to disk.
type MetaStore struct {
	path string
}

// NewMetaStore creates a meta store at the given directory.
func NewMetaStore(dir string) (*MetaStore, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("meta: mkdir: %w", err)
	}
	return &MetaStore{path: filepath.Join(dir, "meta.json")}, nil
}

// Load reads meta from disk. Returns zero-value Meta if file doesn't exist.
func (m *MetaStore) Load() (Meta, error) {
	data, err := os.ReadFile(m.path)
	if err != nil {
		if os.IsNotExist(err) {
			return Meta{}, nil // fresh start
		}
		return Meta{}, fmt.Errorf("meta: read: %w", err)
	}

	var meta Meta
	if err := json.Unmarshal(data, &meta); err != nil {
		return Meta{}, fmt.Errorf("meta: unmarshal: %w", err)
	}
	return meta, nil
}

// Save writes meta to disk atomically (write to tmp, rename).
func (m *MetaStore) Save(meta Meta) error {
	data, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("meta: marshal: %w", err)
	}

	// Atomic write: write to temp file, then rename
	tmp := m.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err != nil {
		return fmt.Errorf("meta: write tmp: %w", err)
	}
	if err := os.Rename(tmp, m.path); err != nil {
		return fmt.Errorf("meta: rename: %w", err)
	}
	return nil
}
