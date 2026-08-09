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
	mu         sync.Mutex
	entries    []LogEntry
	startIndex uint64 // index of the first entry in entries[] (after compaction)
}

// NewLog creates an empty log.
func NewLog() *Log {
	return &Log{
		entries:    make([]LogEntry, 0),
		startIndex: 0, // 0 means entries[0] is index 1
	}
}

// SetStartIndex sets the logical start index (after snapshot restore).
// This means the log starts at startIndex+1.
func (l *Log) SetStartIndex(index uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.startIndex = index
}

// StartIndex returns the snapshot index (entries before this are compacted).
func (l *Log) StartIndex() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.startIndex
}

// CompactBefore removes all entries with index <= snapshotIndex from memory.
func (l *Log) CompactBefore(snapshotIndex uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()

	// Find how many entries to remove
	removeCount := 0
	for i, e := range l.entries {
		if e.Index <= snapshotIndex {
			removeCount = i + 1
		} else {
			break
		}
	}

	if removeCount > 0 {
		l.entries = l.entries[removeCount:]
		l.startIndex = snapshotIndex
	}
}

// Append adds a command to the log and returns the new entry.
func (l *Log) Append(cmd json.RawMessage) LogEntry {
	l.mu.Lock()
	defer l.mu.Unlock()

	nextIndex := l.startIndex + uint64(len(l.entries)) + 1
	entry := LogEntry{
		Index:   nextIndex,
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

	if index <= l.startIndex {
		return LogEntry{}, false // compacted
	}
	offset := index - l.startIndex - 1
	if offset >= uint64(len(l.entries)) {
		return LogEntry{}, false
	}
	return l.entries[offset], true
}

// Slice returns entries from 'from' to 'to' (inclusive, 1-based).
func (l *Log) Slice(from, to uint64) []LogEntry {
	l.mu.Lock()
	defer l.mu.Unlock()

	if from <= l.startIndex {
		from = l.startIndex + 1
	}
	last := l.startIndex + uint64(len(l.entries))
	if to > last {
		to = last
	}
	if from > to {
		return nil
	}

	startOff := from - l.startIndex - 1
	endOff := to - l.startIndex
	result := make([]LogEntry, endOff-startOff)
	copy(result, l.entries[startOff:endOff])
	return result
}

// LastIndex returns the index of the last entry (0 if empty, startIndex if only compacted).
func (l *Log) LastIndex() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.startIndex + uint64(len(l.entries))
}

// Len returns the number of entries currently in memory.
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
