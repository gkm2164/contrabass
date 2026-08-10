package storage

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/gyeongm/contrabass/raft"
)

// WAL (Write-Ahead Log) persists log entries to disk.
// Format: one JSON-encoded LogEntry per line (newline-delimited JSON).
type WAL struct {
	mu      sync.Mutex
	file    *os.File
	dir     string
	encoder *json.Encoder
}

// NewWAL opens (or creates) a WAL file in the given directory.
func NewWAL(dir string) (*WAL, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("wal: mkdir %s: %w", dir, err)
	}

	path := filepath.Join(dir, "wal.log")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("wal: open %s: %w", path, err)
	}

	w := &WAL{
		file:    f,
		dir:     dir,
		encoder: json.NewEncoder(f),
	}
	return w, nil
}

// Append writes a log entry to disk (fsync for durability).
func (w *WAL) Append(entry raft.LogEntry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if err := w.encoder.Encode(entry); err != nil {
		return fmt.Errorf("wal: encode: %w", err)
	}

	// fsync to guarantee durability
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("wal: sync: %w", err)
	}

	return nil
}

// AppendBatch writes multiple entries and fsyncs once.
func (w *WAL) AppendBatch(entries []raft.LogEntry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	for _, entry := range entries {
		if err := w.encoder.Encode(entry); err != nil {
			return fmt.Errorf("wal: encode: %w", err)
		}
	}

	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("wal: sync: %w", err)
	}

	return nil
}

// ReadAll reads all entries from the WAL file (for recovery).
func (w *WAL) ReadAll() ([]raft.LogEntry, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Seek to beginning
	if _, err := w.file.Seek(0, 0); err != nil {
		return nil, fmt.Errorf("wal: seek: %w", err)
	}

	var entries []raft.LogEntry
	scanner := bufio.NewScanner(w.file)
	// Increase buffer for large entries
	scanner.Buffer(make([]byte, 1024*1024), 1024*1024)

	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var entry raft.LogEntry
		if err := json.Unmarshal(line, &entry); err != nil {
			return nil, fmt.Errorf("wal: unmarshal: %w", err)
		}
		entries = append(entries, entry)
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("wal: scan: %w", err)
	}

	// Seek back to end for future appends
	if _, err := w.file.Seek(0, 2); err != nil {
		return nil, fmt.Errorf("wal: seek end: %w", err)
	}

	return entries, nil
}

// Truncate removes the WAL file and starts fresh (used after snapshot).
func (w *WAL) Truncate() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	path := w.file.Name()
	w.file.Close()

	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("wal: truncate: %w", err)
	}
	w.file = f
	w.encoder = json.NewEncoder(f)
	return nil
}

// TruncateBefore removes all entries with index <= snapshotIndex.
// Rewrites the WAL file keeping only entries after the snapshot.
func (w *WAL) TruncateBefore(snapshotIndex uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Read all current entries
	if _, err := w.file.Seek(0, 0); err != nil {
		return fmt.Errorf("wal: seek: %w", err)
	}

	var keep []raft.LogEntry
	scanner := bufio.NewScanner(w.file)
	scanner.Buffer(make([]byte, 1024*1024), 1024*1024)

	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var entry raft.LogEntry
		if err := json.Unmarshal(line, &entry); err != nil {
			continue
		}
		if entry.Index > snapshotIndex {
			keep = append(keep, entry)
		}
	}

	// Rewrite the file with only kept entries
	path := w.file.Name()
	w.file.Close()

	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("wal: truncate create: %w", err)
	}

	enc := json.NewEncoder(f)
	for _, entry := range keep {
		if err := enc.Encode(entry); err != nil {
			f.Close()
			return fmt.Errorf("wal: truncate encode: %w", err)
		}
	}

	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("wal: truncate sync: %w", err)
	}

	w.file = f
	w.encoder = json.NewEncoder(f)

	fmt.Printf("[wal] Truncated entries <= %d (%d entries remaining)\n", snapshotIndex, len(keep))
	return nil
}

// Close closes the WAL file.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Close()
}
