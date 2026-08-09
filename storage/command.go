package storage

import "encoding/json"

// Command represents a state machine operation applied via the log.
type Command struct {
	Op       string          `json:"op"`                 // create_db, drop_db, create_table, drop_table, put, delete
	Database string          `json:"database,omitempty"`
	Table    string          `json:"table,omitempty"`
	Key      string          `json:"key,omitempty"`
	Value    json.RawMessage `json:"value,omitempty"`
}
