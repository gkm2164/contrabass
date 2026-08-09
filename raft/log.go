package raft

import (
	"encoding/json"
	"sync"
)

// LogEntry represents a single entry in the replicated log.
type LogEntry struct {
	Index   uint64          `json:"index"`
	Term    uint64          `json:"term"`    // Used in Phase 2 (Raft), 0 for now
	Command json.RawMessage `json:"command"`
}

// Log is an append-only sequence of entries.
type Log struct {
	mu      sync.Mutex
	entries []LogEntry
}

// NewLog creates an empty log.
func NewLog() *Log {
	return &Log{
		entries: make([]LogEntry, 0),
	}
}

// Append adds a command to the log and returns the new entry.
func (l *Log) Append(cmd json.RawMessage) LogEntry {
	l.mu.Lock()
	defer l.mu.Unlock()

	entry := LogEntry{
		Index:   uint64(len(l.entries)) + 1, // 1-based index
		Term:    0,
		Command: cmd,
	}
	l.entries = append(l.entries, entry)
	return entry
}

// Get returns the entry at the given 1-based index.
func (l *Log) Get(index uint64) (LogEntry, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if index < 1 || index > uint64(len(l.entries)) {
		return LogEntry{}, false
	}
	return l.entries[index-1], true
}

// Slice returns entries from 'from' to 'to' (inclusive, 1-based).
func (l *Log) Slice(from, to uint64) []LogEntry {
	l.mu.Lock()
	defer l.mu.Unlock()

	if from < 1 {
		from = 1
	}
	last := uint64(len(l.entries))
	if to > last {
		to = last
	}
	if from > to {
		return nil
	}
	result := make([]LogEntry, to-from+1)
	copy(result, l.entries[from-1:to])
	return result
}

// LastIndex returns the index of the last entry (0 if empty).
func (l *Log) LastIndex() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return uint64(len(l.entries))
}

// Len returns the number of entries.
func (l *Log) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.entries)
}

// AppendEntry adds a pre-built entry (used by Raft replication).
func (l *Log) AppendEntry(entry LogEntry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entries = append(l.entries, entry)
}

// TruncateFrom removes all entries from index onwards (inclusive, 1-based).
func (l *Log) TruncateFrom(index uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if index < 1 || index > uint64(len(l.entries))+1 {
		return
	}
	l.entries = l.entries[:index-1]
}
