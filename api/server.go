package api

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/gyeongm/contrabass/raft"
	"github.com/gyeongm/contrabass/storage"
)

// Server handles HTTP requests and routes writes through the log.
type Server struct {
	log     *raft.Log
	sm      *storage.StateMachine
	wal     *storage.WAL
	snapMgr *storage.SnapshotManager
	snapThreshold uint64 // snapshot every N entries since last snapshot
	lastSnapshotIndex uint64
}

// NewServer creates a new API server.
func NewServer(log *raft.Log, sm *storage.StateMachine) *Server {
	return &Server{log: log, sm: sm, snapThreshold: 1000}
}

// SetWAL enables WAL persistence for the standalone server.
func (s *Server) SetWAL(wal *storage.WAL) {
	s.wal = wal
}

// SetSnapshotManager enables periodic snapshotting.
func (s *Server) SetSnapshotManager(mgr *storage.SnapshotManager, lastSnapIndex uint64) {
	s.snapMgr = mgr
	s.lastSnapshotIndex = lastSnapIndex
}

// SetSnapshotThreshold sets how many entries between snapshots.
func (s *Server) SetSnapshotThreshold(n uint64) {
	s.snapThreshold = n
}

// Handler returns the HTTP handler with all routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	// Status & log inspection
	mux.HandleFunc("GET /status", s.handleStatus)
	mux.HandleFunc("GET /log", s.handleLog)

	// Database CRUD
	mux.HandleFunc("GET /db", s.handleListDatabases)
	mux.HandleFunc("POST /db/{database}", s.handleCreateDatabase)
	mux.HandleFunc("DELETE /db/{database}", s.handleDropDatabase)

	// Table CRUD
	mux.HandleFunc("GET /db/{database}", s.handleListTables)
	mux.HandleFunc("POST /db/{database}/{table}", s.handleCreateTable)
	mux.HandleFunc("DELETE /db/{database}/{table}", s.handleDropTable)

	// Document CRUD
	mux.HandleFunc("GET /db/{database}/{table}", s.handleListKeys)
	mux.HandleFunc("PUT /db/{database}/{table}/{key}", s.handlePut)
	mux.HandleFunc("GET /db/{database}/{table}/{key}", s.handleGet)
	mux.HandleFunc("DELETE /db/{database}/{table}/{key}", s.handleDelete)

	return mux
}

// --- Write handlers (go through log) ---

func (s *Server) handleCreateDatabase(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("database")
	s.proposeAndRespond(w, storage.Command{Op: "create_db", Database: db})
}

func (s *Server) handleDropDatabase(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("database")
	s.proposeAndRespond(w, storage.Command{Op: "drop_db", Database: db})
}

func (s *Server) handleCreateTable(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("database")
	table := r.PathValue("table")
	s.proposeAndRespond(w, storage.Command{Op: "create_table", Database: db, Table: table})
}

func (s *Server) handleDropTable(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("database")
	table := r.PathValue("table")
	s.proposeAndRespond(w, storage.Command{Op: "drop_table", Database: db, Table: table})
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("database")
	table := r.PathValue("table")
	key := r.PathValue("key")

	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "failed to read body")
		return
	}
	if !json.Valid(body) {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}

	s.proposeAndRespond(w, storage.Command{
		Op:       "put",
		Database: db,
		Table:    table,
		Key:      key,
		Value:    body,
	})
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("database")
	table := r.PathValue("table")
	key := r.PathValue("key")
	s.proposeAndRespond(w, storage.Command{Op: "delete", Database: db, Table: table, Key: key})
}

// proposeAndRespond appends the command to the log, applies it, and responds.
func (s *Server) proposeAndRespond(w http.ResponseWriter, cmd storage.Command) {
	cmdBytes, err := json.Marshal(cmd)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "marshal error")
		return
	}

	// 1. Append to in-memory log
	entry := s.log.Append(cmdBytes)

	// 2. Persist to WAL (write-ahead!)
	if s.wal != nil {
		if err := s.wal.Append(entry); err != nil {
			writeError(w, http.StatusInternalServerError, "WAL write failed: "+err.Error())
			return
		}
	}

	// 3. Apply to state machine
	result, err := s.sm.Apply(cmd)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	// 4. Respond
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"ok":     true,
		"index":  entry.Index,
		"result": result,
	})

	// 5. Maybe trigger snapshot (async-ish, after response)
	s.maybeSnapshot(entry.Index)
}

// maybeSnapshot checks if it's time to create a snapshot.
func (s *Server) maybeSnapshot(currentIndex uint64) {
	if s.snapMgr == nil || s.wal == nil {
		return
	}
	if currentIndex-s.lastSnapshotIndex < s.snapThreshold {
		return
	}

	// Time to snapshot
	entry, ok := s.log.Get(currentIndex)
	if !ok {
		return
	}

	meta, err := s.snapMgr.Create(s.sm, currentIndex, entry.Term)
	if err != nil {
		fmt.Printf("[snapshot] Error creating snapshot: %v\n", err)
		return
	}

	// Truncate WAL (keep only entries after snapshot)
	if err := s.wal.TruncateBefore(meta.LastIncludedIndex); err != nil {
		fmt.Printf("[snapshot] Error truncating WAL: %v\n", err)
		return
	}

	// Compact in-memory log
	s.log.CompactBefore(meta.LastIncludedIndex)
	s.lastSnapshotIndex = meta.LastIncludedIndex
}

// --- Read handlers (direct from state machine) ---

func (s *Server) handleListDatabases(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.sm.ListDatabases())
}

func (s *Server) handleListTables(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("database")
	tables, err := s.sm.ListTables(db)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, tables)
}

func (s *Server) handleListKeys(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("database")
	table := r.PathValue("table")
	keys, err := s.sm.ListKeys(db, table)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, keys)
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("database")
	table := r.PathValue("table")
	key := r.PathValue("key")

	doc, err := s.sm.Get(db, table, key)
	if err != nil {
		if strings.Contains(err.Error(), "not found") {
			writeError(w, http.StatusNotFound, err.Error())
		} else {
			writeError(w, http.StatusInternalServerError, err.Error())
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(doc)
}

// --- Status & debug ---

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"node":       "standalone",
		"log_length": s.log.Len(),
		"databases":  len(s.sm.ListDatabases()),
	})
}

func (s *Server) handleLog(w http.ResponseWriter, r *http.Request) {
	last := s.log.LastIndex()

	// Default: show last 25 entries
	limit := uint64(25)
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil && n > 0 {
			limit = n
		}
	}

	// Explicit from/to override the limit behavior
	from := uint64(0)
	to := last
	hasExplicit := false

	if v := r.URL.Query().Get("from"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			from = n
			hasExplicit = true
		}
	}
	if v := r.URL.Query().Get("to"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			to = n
			hasExplicit = true
		}
	}

	// If no explicit range, use limit (most recent N)
	if !hasExplicit {
		if last > limit {
			from = last - limit + 1
		} else {
			from = 1
		}
		to = last
	}

	entries := s.log.Slice(from, to)
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"entries":    entries,
		"total":     last,
		"showing":   fmt.Sprintf("%d-%d", from, to),
	})
}

// --- Helpers ---

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"ok":    false,
		"error": msg,
	})
}

// Start runs the HTTP server.
func (s *Server) Start(port int) error {
	addr := fmt.Sprintf(":%d", port)
	fmt.Printf("contrabass listening on %s\n", addr)
	return http.ListenAndServe(addr, s.Handler())
}
