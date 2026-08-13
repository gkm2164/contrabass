package storage

import "encoding/json"

// Command represents a state machine operation applied via the log.
type Command struct {
	Op          string          `json:"op"`                    // create_db, drop_db, create_table, drop_table, put, delete, tx_begin, tx_write, tx_delete, tx_commit, tx_abort
	Database    string          `json:"database,omitempty"`
	Table       string          `json:"table,omitempty"`
	Key         string          `json:"key,omitempty"`
	Value       json.RawMessage `json:"value,omitempty"`
	IfVersion   *uint64         `json:"if_version,omitempty"`   // conditional write: only succeed if current version matches
	TxID        uint64          `json:"tx_id,omitempty"`        // transaction ID (for tx_* ops)
	ReadVersion uint64          `json:"read_version,omitempty"` // snapshot version (for tx_begin)
}

// Version represents a single point-in-time value for a document.
type Version struct {
	Value   json.RawMessage `json:"value,omitempty"` // nil if tombstone
	Index   uint64          `json:"index"`           // log index when this version was written
	Deleted bool            `json:"deleted,omitempty"`
}

// Document wraps a stored value with version history for MVCC.
type Document struct {
	Current *Version   `json:"current"`           // latest version (fast path)
	History []*Version `json:"history,omitempty"` // older versions, sorted by index ascending
}

// ReadAt returns the value visible at the given log index (MVCC snapshot read).
// Returns nil if the document didn't exist at that point.
func (d *Document) ReadAt(readVersion uint64) *Version {
	// Check current first (fast path for latest readers)
	if d.Current != nil && d.Current.Index <= readVersion {
		return d.Current
	}

	// Search history from newest to oldest
	for i := len(d.History) - 1; i >= 0; i-- {
		if d.History[i].Index <= readVersion {
			return d.History[i]
		}
	}

	return nil // didn't exist at that version
}

// LatestVersion returns the current version number (log index of last write).
func (d *Document) LatestVersion() uint64 {
	if d.Current == nil {
		return 0
	}
	return d.Current.Index
}

// CreatedAt returns the log index of the first version.
func (d *Document) CreatedAt() uint64 {
	if len(d.History) > 0 {
		return d.History[0].Index
	}
	if d.Current != nil {
		return d.Current.Index
	}
	return 0
}

// IsDeleted returns true if the latest version is a tombstone.
func (d *Document) IsDeleted() bool {
	return d.Current != nil && d.Current.Deleted
}

// Append adds a new version, pushing current to history.
func (d *Document) Append(v *Version) {
	if d.Current != nil {
		d.History = append(d.History, d.Current)
	}
	d.Current = v
}

// GC removes versions older than the watermark, keeping at most one version
// at or below the watermark (the floor version that older TXs might still need).
func (d *Document) GC(watermark uint64) {
	if len(d.History) == 0 {
		return
	}

	// Find the last index that is < watermark
	cutoff := -1
	for i, v := range d.History {
		if v.Index < watermark {
			cutoff = i
		} else {
			break
		}
	}

	// Keep the one just below watermark (floor), remove everything before it
	if cutoff > 0 {
		d.History = d.History[cutoff:]
	}
}
