package storage

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// SnapshotMeta contains metadata about a snapshot.
type SnapshotMeta struct {
	LastIncludedIndex uint64    `json:"last_included_index"`
	LastIncludedTerm  uint64    `json:"last_included_term"`
	CreatedAt         time.Time `json:"created_at"`
}

// SnapshotData is the full snapshot file on disk.
type SnapshotData struct {
	Meta  SnapshotMeta               `json:"meta"`
	State map[string]*DatabaseSnapshot `json:"state"`
}

// DatabaseSnapshot is the serialized form of a Database.
type DatabaseSnapshot struct {
	Tables map[string]*TableSnapshot `json:"tables"`
}

// TableSnapshot is the serialized form of a Table.
type TableSnapshot struct {
	Documents map[string]json.RawMessage `json:"documents"`
}

// SnapshotManager handles creating, saving, loading, and cleaning snapshots.
type SnapshotManager struct {
	dir      string
	maxKeep  int // how many snapshots to retain (default 2)
}

// NewSnapshotManager creates a new snapshot manager.
func NewSnapshotManager(dir string) (*SnapshotManager, error) {
	snapDir := filepath.Join(dir, "snapshots")
	if err := os.MkdirAll(snapDir, 0755); err != nil {
		return nil, fmt.Errorf("snapshot: mkdir %s: %w", snapDir, err)
	}
	return &SnapshotManager{dir: snapDir, maxKeep: 2}, nil
}

// Create takes a snapshot of the state machine and saves it to disk.
func (m *SnapshotManager) Create(sm *StateMachine, lastIndex uint64, lastTerm uint64) (*SnapshotMeta, error) {
	sm.mu.RLock()
	state := make(map[string]*DatabaseSnapshot)
	for dbName, db := range sm.Databases {
		dbSnap := &DatabaseSnapshot{
			Tables: make(map[string]*TableSnapshot),
		}
		for tblName, tbl := range db.Tables {
			tblSnap := &TableSnapshot{
				Documents: make(map[string]json.RawMessage),
			}
			for k, v := range tbl.Documents {
				tblSnap.Documents[k] = v
			}
			dbSnap.Tables[tblName] = tblSnap
		}
		state[dbName] = dbSnap
	}
	sm.mu.RUnlock()

	meta := SnapshotMeta{
		LastIncludedIndex: lastIndex,
		LastIncludedTerm:  lastTerm,
		CreatedAt:         time.Now(),
	}

	data := SnapshotData{
		Meta:  meta,
		State: state,
	}

	// Write to temp file then rename (atomic)
	filename := fmt.Sprintf("snapshot-%d.json", lastIndex)
	path := filepath.Join(m.dir, filename)
	tmpPath := path + ".tmp"

	f, err := os.Create(tmpPath)
	if err != nil {
		return nil, fmt.Errorf("snapshot: create %s: %w", tmpPath, err)
	}

	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	if err := enc.Encode(data); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return nil, fmt.Errorf("snapshot: encode: %w", err)
	}

	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return nil, fmt.Errorf("snapshot: sync: %w", err)
	}
	f.Close()

	if err := os.Rename(tmpPath, path); err != nil {
		return nil, fmt.Errorf("snapshot: rename: %w", err)
	}

	// Clean old snapshots
	m.cleanup()

	fmt.Printf("[snapshot] Created at index %d (term %d)\n", lastIndex, lastTerm)
	return &meta, nil
}

// LoadLatest loads the most recent snapshot from disk.
func (m *SnapshotManager) LoadLatest() (*SnapshotData, error) {
	files, err := m.listFiles()
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, nil // no snapshot exists
	}

	// Last file = highest index
	path := filepath.Join(m.dir, files[len(files)-1])
	return m.loadFile(path)
}

// Restore applies a snapshot to the state machine, replacing all current state.
func (m *SnapshotManager) Restore(sm *StateMachine, data *SnapshotData) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	// Clear current state
	sm.Databases = make(map[string]*Database)

	// Rebuild from snapshot
	for dbName, dbSnap := range data.State {
		db := &Database{
			Name:   dbName,
			Tables: make(map[string]*Table),
		}
		for tblName, tblSnap := range dbSnap.Tables {
			tbl := &Table{
				Name:      tblName,
				Documents: make(map[string]json.RawMessage),
			}
			for k, v := range tblSnap.Documents {
				tbl.Documents[k] = v
			}
			db.Tables[tblName] = tbl
		}
		sm.Databases[dbName] = db
	}
}

// LatestMeta returns the metadata of the latest snapshot, or nil if none exists.
func (m *SnapshotManager) LatestMeta() *SnapshotMeta {
	data, err := m.LoadLatest()
	if err != nil || data == nil {
		return nil
	}
	return &data.Meta
}

// --- internal helpers ---

func (m *SnapshotManager) loadFile(path string) (*SnapshotData, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("snapshot: open %s: %w", path, err)
	}
	defer f.Close()

	var data SnapshotData
	if err := json.NewDecoder(f).Decode(&data); err != nil {
		return nil, fmt.Errorf("snapshot: decode %s: %w", path, err)
	}
	return &data, nil
}

func (m *SnapshotManager) listFiles() ([]string, error) {
	entries, err := os.ReadDir(m.dir)
	if err != nil {
		return nil, fmt.Errorf("snapshot: readdir %s: %w", m.dir, err)
	}

	var files []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasPrefix(e.Name(), "snapshot-") && strings.HasSuffix(e.Name(), ".json") {
			files = append(files, e.Name())
		}
	}
	sort.Strings(files) // lexicographic = numeric order (snapshot-00001.json < snapshot-00002.json)
	return files, nil
}

func (m *SnapshotManager) cleanup() {
	files, err := m.listFiles()
	if err != nil || len(files) <= m.maxKeep {
		return
	}

	// Remove oldest, keep maxKeep most recent
	toRemove := files[:len(files)-m.maxKeep]
	for _, f := range toRemove {
		path := filepath.Join(m.dir, f)
		os.Remove(path)
		fmt.Printf("[snapshot] Removed old snapshot: %s\n", f)
	}
}
