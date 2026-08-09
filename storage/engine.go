package storage

import (
	"encoding/json"
	"fmt"
	"sync"
)

// Database holds a set of tables.
type Database struct {
	Name   string
	Tables map[string]*Table
}

// Table holds key-value documents.
type Table struct {
	Name      string
	Documents map[string]json.RawMessage
}

// StateMachine is the in-memory state derived from applying log entries.
type StateMachine struct {
	mu        sync.RWMutex
	Databases map[string]*Database
}

// NewStateMachine creates an empty state machine.
func NewStateMachine() *StateMachine {
	return &StateMachine{
		Databases: make(map[string]*Database),
	}
}

// Apply executes a command against the state machine. Returns a result or error.
func (sm *StateMachine) Apply(cmd Command) (interface{}, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	switch cmd.Op {
	case "create_db":
		return sm.createDatabase(cmd.Database)
	case "drop_db":
		return sm.dropDatabase(cmd.Database)
	case "create_table":
		return sm.createTable(cmd.Database, cmd.Table)
	case "drop_table":
		return sm.dropTable(cmd.Database, cmd.Table)
	case "put":
		return sm.put(cmd.Database, cmd.Table, cmd.Key, cmd.Value)
	case "delete":
		return sm.delete(cmd.Database, cmd.Table, cmd.Key)
	default:
		return nil, fmt.Errorf("unknown operation: %s", cmd.Op)
	}
}

// --- Database operations ---

func (sm *StateMachine) createDatabase(name string) (interface{}, error) {
	if name == "" {
		return nil, fmt.Errorf("database name required")
	}
	if _, exists := sm.Databases[name]; exists {
		return nil, fmt.Errorf("database %q already exists", name)
	}
	sm.Databases[name] = &Database{
		Name:   name,
		Tables: make(map[string]*Table),
	}
	return map[string]string{"created": name}, nil
}

func (sm *StateMachine) dropDatabase(name string) (interface{}, error) {
	if _, exists := sm.Databases[name]; !exists {
		return nil, fmt.Errorf("database %q not found", name)
	}
	delete(sm.Databases, name)
	return map[string]string{"dropped": name}, nil
}

// --- Table operations ---

func (sm *StateMachine) createTable(dbName, tableName string) (interface{}, error) {
	db, exists := sm.Databases[dbName]
	if !exists {
		return nil, fmt.Errorf("database %q not found", dbName)
	}
	if tableName == "" {
		return nil, fmt.Errorf("table name required")
	}
	if _, exists := db.Tables[tableName]; exists {
		return nil, fmt.Errorf("table %q already exists in %q", tableName, dbName)
	}
	db.Tables[tableName] = &Table{
		Name:      tableName,
		Documents: make(map[string]json.RawMessage),
	}
	return map[string]string{"created": dbName + "/" + tableName}, nil
}

func (sm *StateMachine) dropTable(dbName, tableName string) (interface{}, error) {
	db, exists := sm.Databases[dbName]
	if !exists {
		return nil, fmt.Errorf("database %q not found", dbName)
	}
	if _, exists := db.Tables[tableName]; !exists {
		return nil, fmt.Errorf("table %q not found in %q", tableName, dbName)
	}
	delete(db.Tables, tableName)
	return map[string]string{"dropped": dbName + "/" + tableName}, nil
}

// --- Document operations ---

func (sm *StateMachine) put(dbName, tableName, key string, value json.RawMessage) (interface{}, error) {
	db, exists := sm.Databases[dbName]
	if !exists {
		return nil, fmt.Errorf("database %q not found", dbName)
	}
	tbl, exists := db.Tables[tableName]
	if !exists {
		return nil, fmt.Errorf("table %q not found in %q", tableName, dbName)
	}
	if key == "" {
		return nil, fmt.Errorf("key required")
	}
	tbl.Documents[key] = value
	return map[string]string{"put": dbName + "/" + tableName + "/" + key}, nil
}

func (sm *StateMachine) delete(dbName, tableName, key string) (interface{}, error) {
	db, exists := sm.Databases[dbName]
	if !exists {
		return nil, fmt.Errorf("database %q not found", dbName)
	}
	tbl, exists := db.Tables[tableName]
	if !exists {
		return nil, fmt.Errorf("table %q not found in %q", tableName, dbName)
	}
	if _, exists := tbl.Documents[key]; !exists {
		return nil, fmt.Errorf("key %q not found in %q/%q", key, dbName, tableName)
	}
	delete(tbl.Documents, key)
	return map[string]string{"deleted": dbName + "/" + tableName + "/" + key}, nil
}

// --- Read operations (no log needed) ---

// ListDatabases returns all database names.
func (sm *StateMachine) ListDatabases() []string {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	names := make([]string, 0, len(sm.Databases))
	for name := range sm.Databases {
		names = append(names, name)
	}
	return names
}

// ListTables returns all table names in a database.
func (sm *StateMachine) ListTables(dbName string) ([]string, error) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	db, exists := sm.Databases[dbName]
	if !exists {
		return nil, fmt.Errorf("database %q not found", dbName)
	}
	names := make([]string, 0, len(db.Tables))
	for name := range db.Tables {
		names = append(names, name)
	}
	return names, nil
}

// ListKeys returns all keys in a table.
func (sm *StateMachine) ListKeys(dbName, tableName string) ([]string, error) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	db, exists := sm.Databases[dbName]
	if !exists {
		return nil, fmt.Errorf("database %q not found", dbName)
	}
	tbl, exists := db.Tables[tableName]
	if !exists {
		return nil, fmt.Errorf("table %q not found in %q", tableName, dbName)
	}
	keys := make([]string, 0, len(tbl.Documents))
	for k := range tbl.Documents {
		keys = append(keys, k)
	}
	return keys, nil
}

// Get returns a document by key.
func (sm *StateMachine) Get(dbName, tableName, key string) (json.RawMessage, error) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	db, exists := sm.Databases[dbName]
	if !exists {
		return nil, fmt.Errorf("database %q not found", dbName)
	}
	tbl, exists := db.Tables[tableName]
	if !exists {
		return nil, fmt.Errorf("table %q not found in %q", tableName, dbName)
	}
	doc, exists := tbl.Documents[key]
	if !exists {
		return nil, fmt.Errorf("key %q not found in %q/%q", key, dbName, tableName)
	}
	return doc, nil
}
