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
	Documents map[string]*Document
}

// StateMachine is the in-memory state derived from applying log entries.
type StateMachine struct {
	mu         sync.RWMutex
	Databases  map[string]*Database
	PendingTxs map[uint64]*PendingTx // active transactions (journal-driven)
}

// PendingTx holds buffered writes for a transaction that hasn't committed yet.
type PendingTx struct {
	ID          uint64
	ReadVersion uint64
	Writes      []PendingWrite
	ReadSet     map[string]uint64 // "db/table/key" -> version at read time
}

// PendingWrite is a single buffered write in a pending transaction.
type PendingWrite struct {
	Database string
	Table    string
	Key      string
	Value    json.RawMessage
	IsDelete bool
}

// NewStateMachine creates an empty state machine.
func NewStateMachine() *StateMachine {
	return &StateMachine{
		Databases:  make(map[string]*Database),
		PendingTxs: make(map[uint64]*PendingTx),
	}
}

// Apply executes a command against the state machine at the given log index.
func (sm *StateMachine) Apply(cmd Command, logIndex uint64) (interface{}, error) {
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
		return sm.put(cmd.Database, cmd.Table, cmd.Key, cmd.Value, cmd.IfVersion, logIndex)
	case "delete":
		return sm.delete(cmd.Database, cmd.Table, cmd.Key, cmd.IfVersion, logIndex)
	case "tx_begin":
		return sm.txBegin(cmd.TxID, cmd.ReadVersion)
	case "tx_write":
		return sm.txWrite(cmd.TxID, cmd.Database, cmd.Table, cmd.Key, cmd.Value)
	case "tx_delete":
		return sm.txDelete(cmd.TxID, cmd.Database, cmd.Table, cmd.Key)
	case "tx_commit":
		return sm.txCommit(cmd.TxID, logIndex)
	case "tx_abort":
		return sm.txAbort(cmd.TxID)
	default:
		return nil, fmt.Errorf("unknown operation: %s", cmd.Op)
	}
}

// ApplyNoIndex is a backward-compatible Apply without logIndex (uses 0).
// Used during snapshot restore where index tracking is handled separately.
func (sm *StateMachine) ApplyNoIndex(cmd Command) (interface{}, error) {
	return sm.Apply(cmd, 0)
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
		Documents: make(map[string]*Document),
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

// ConflictError is returned when a conditional write fails.
type ConflictError struct {
	Expected uint64
	Actual   uint64
}

func (e *ConflictError) Error() string {
	return fmt.Sprintf("version conflict: expected %d, actual %d", e.Expected, e.Actual)
}

func (sm *StateMachine) put(dbName, tableName, key string, value json.RawMessage, ifVersion *uint64, logIndex uint64) (interface{}, error) {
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

	existing := tbl.Documents[key]

	// Conditional write check
	if ifVersion != nil {
		if existing == nil {
			return nil, &ConflictError{Expected: *ifVersion, Actual: 0}
		}
		if existing.LatestVersion() != *ifVersion {
			return nil, &ConflictError{Expected: *ifVersion, Actual: existing.LatestVersion()}
		}
	}

	// Create or append version
	newVersion := &Version{
		Value:   value,
		Index:   logIndex,
		Deleted: false,
	}

	if existing == nil {
		existing = &Document{}
		tbl.Documents[key] = existing
	}
	existing.Append(newVersion)

	return map[string]interface{}{
		"put":     dbName + "/" + tableName + "/" + key,
		"version": logIndex,
	}, nil
}

func (sm *StateMachine) delete(dbName, tableName, key string, ifVersion *uint64, logIndex uint64) (interface{}, error) {
	db, exists := sm.Databases[dbName]
	if !exists {
		return nil, fmt.Errorf("database %q not found", dbName)
	}
	tbl, exists := db.Tables[tableName]
	if !exists {
		return nil, fmt.Errorf("table %q not found in %q", tableName, dbName)
	}
	existing := tbl.Documents[key]
	if existing == nil || existing.IsDeleted() {
		return nil, fmt.Errorf("key %q not found in %q/%q", key, dbName, tableName)
	}

	// Conditional delete check
	if ifVersion != nil {
		if existing.LatestVersion() != *ifVersion {
			return nil, &ConflictError{Expected: *ifVersion, Actual: existing.LatestVersion()}
		}
	}

	// Append tombstone version (don't actually remove -- MVCC needs history)
	tombstone := &Version{
		Value:   nil,
		Index:   logIndex,
		Deleted: true,
	}
	existing.Append(tombstone)

	return map[string]string{"deleted": dbName + "/" + tableName + "/" + key}, nil
}

// --- Transaction operations (journal-driven) ---

func (sm *StateMachine) txBegin(txID uint64, readVersion uint64) (interface{}, error) {
	if _, exists := sm.PendingTxs[txID]; exists {
		return nil, fmt.Errorf("transaction %d already exists", txID)
	}
	sm.PendingTxs[txID] = &PendingTx{
		ID:          txID,
		ReadVersion: readVersion,
		ReadSet:     make(map[string]uint64),
	}
	return map[string]interface{}{
		"tx_id":        txID,
		"read_version": readVersion,
	}, nil
}

func (sm *StateMachine) txWrite(txID uint64, db, table, key string, value json.RawMessage) (interface{}, error) {
	tx, exists := sm.PendingTxs[txID]
	if !exists {
		return nil, fmt.Errorf("transaction %d not found", txID)
	}
	tx.Writes = append(tx.Writes, PendingWrite{
		Database: db, Table: table, Key: key, Value: value, IsDelete: false,
	})
	return map[string]interface{}{
		"buffered": true,
		"tx_id":    txID,
		"writes":   len(tx.Writes),
	}, nil
}

func (sm *StateMachine) txDelete(txID uint64, db, table, key string) (interface{}, error) {
	tx, exists := sm.PendingTxs[txID]
	if !exists {
		return nil, fmt.Errorf("transaction %d not found", txID)
	}
	tx.Writes = append(tx.Writes, PendingWrite{
		Database: db, Table: table, Key: key, IsDelete: true,
	})
	return map[string]interface{}{
		"buffered": true,
		"tx_id":    txID,
		"writes":   len(tx.Writes),
	}, nil
}

func (sm *StateMachine) txCommit(txID uint64, logIndex uint64) (interface{}, error) {
	tx, exists := sm.PendingTxs[txID]
	if !exists {
		return nil, fmt.Errorf("transaction %d not found", txID)
	}

	// Conflict detection: check read set
	for rkey, readVer := range tx.ReadSet {
		db, table, key := parseReadKey(rkey)
		dbObj, exists := sm.Databases[db]
		if !exists {
			if readVer != 0 {
				delete(sm.PendingTxs, txID)
				return nil, &ConflictError{Expected: readVer, Actual: 0}
			}
			continue
		}
		tbl, exists := dbObj.Tables[table]
		if !exists {
			if readVer != 0 {
				delete(sm.PendingTxs, txID)
				return nil, &ConflictError{Expected: readVer, Actual: 0}
			}
			continue
		}
		doc := tbl.Documents[key]
		if doc == nil {
			if readVer != 0 {
				delete(sm.PendingTxs, txID)
				return nil, &ConflictError{Expected: readVer, Actual: 0}
			}
			continue
		}
		if doc.LatestVersion() != readVer {
			delete(sm.PendingTxs, txID)
			return nil, &ConflictError{Expected: readVer, Actual: doc.LatestVersion()}
		}
	}

	// All checks passed: apply writes
	results := make([]interface{}, 0, len(tx.Writes))
	for _, w := range tx.Writes {
		var result interface{}
		var err error
		if w.IsDelete {
			result, err = sm.delete(w.Database, w.Table, w.Key, nil, logIndex)
		} else {
			result, err = sm.put(w.Database, w.Table, w.Key, w.Value, nil, logIndex)
		}
		if err != nil {
			delete(sm.PendingTxs, txID)
			return nil, fmt.Errorf("tx apply error: %w", err)
		}
		results = append(results, result)
	}

	delete(sm.PendingTxs, txID)
	return map[string]interface{}{
		"ok":      true,
		"tx_id":   txID,
		"applied": len(results),
		"results": results,
	}, nil
}

func (sm *StateMachine) txAbort(txID uint64) (interface{}, error) {
	if _, exists := sm.PendingTxs[txID]; !exists {
		return nil, fmt.Errorf("transaction %d not found", txID)
	}
	delete(sm.PendingTxs, txID)
	return map[string]interface{}{
		"ok":      true,
		"tx_id":   txID,
		"aborted": true,
	}, nil
}

// TxRead performs a snapshot read for a transaction and records it in the read set.
// Called from API layer (reads don't go through log -- only writes are journaled).
func (sm *StateMachine) TxRead(txID uint64, db, table, key string) (*Version, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	tx, exists := sm.PendingTxs[txID]
	if !exists {
		return nil, fmt.Errorf("transaction %d not found", txID)
	}

	// Check write buffer first (read-your-own-writes)
	for i := len(tx.Writes) - 1; i >= 0; i-- {
		w := tx.Writes[i]
		if w.Database == db && w.Table == table && w.Key == key {
			if w.IsDelete {
				return nil, fmt.Errorf("key %q deleted in this transaction", key)
			}
			return &Version{Value: w.Value, Index: 0}, nil
		}
	}

	// Snapshot read at TX's read_version
	dbObj, exists := sm.Databases[db]
	if !exists {
		return nil, fmt.Errorf("database %q not found", db)
	}
	tbl, exists := dbObj.Tables[table]
	if !exists {
		return nil, fmt.Errorf("table %q not found in %q", table, db)
	}
	doc, exists := tbl.Documents[key]
	if !exists {
		return nil, fmt.Errorf("key %q not found in %q/%q", key, db, table)
	}

	v := doc.ReadAt(tx.ReadVersion)
	if v == nil || v.Deleted {
		return nil, fmt.Errorf("key %q not found at version %d", key, tx.ReadVersion)
	}

	// Record in read set for conflict detection at commit
	tx.ReadSet[db+"/"+table+"/"+key] = v.Index

	return v, nil
}

// --- Read operations (no log needed) ---

// RunGC removes old versions below the watermark across all documents.
// Returns the number of versions removed.
func (sm *StateMachine) RunGC(watermark uint64) int {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	removed := 0
	for _, db := range sm.Databases {
		for _, tbl := range db.Tables {
			for _, doc := range tbl.Documents {
				before := len(doc.History)
				doc.GC(watermark)
				removed += before - len(doc.History)
			}
		}
	}
	return removed
}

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

// ListKeys returns all keys in a table (excluding deleted/tombstoned keys).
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
	for k, doc := range tbl.Documents {
		if !doc.IsDeleted() {
			keys = append(keys, k)
		}
	}
	return keys, nil
}

// Get returns the latest version of a document by key.
func (sm *StateMachine) Get(dbName, tableName, key string) (*Document, error) {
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
	if !exists || doc.IsDeleted() {
		return nil, fmt.Errorf("key %q not found in %q/%q", key, dbName, tableName)
	}
	return doc, nil
}

// GetAt returns the document value visible at a specific log index (MVCC snapshot read).
// Returns the Version visible at that point, or an error if not found.
func (sm *StateMachine) GetAt(dbName, tableName, key string, readVersion uint64) (*Version, error) {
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

	v := doc.ReadAt(readVersion)
	if v == nil || v.Deleted {
		return nil, fmt.Errorf("key %q not found at version %d", key, readVersion)
	}
	return v, nil
}
