package api

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gyeongm/contrabass/raft"
	"github.com/gyeongm/contrabass/storage"
)

// ClusterServer handles HTTP requests in cluster mode (writes via Raft).
type ClusterServer struct {
	log  *raft.Log
	sm   *storage.StateMachine
	node *raft.RaftNode
}

// NewClusterServer creates a cluster-aware API server.
func NewClusterServer(log *raft.Log, sm *storage.StateMachine, node *raft.RaftNode) *ClusterServer {
	return &ClusterServer{log: log, sm: sm, node: node}
}

// RegisterHandlers adds all API routes to the mux.
func (s *ClusterServer) RegisterHandlers(mux *http.ServeMux) {
	// Status & log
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
}

// --- Write handlers (go through Raft) ---

func (s *ClusterServer) handleCreateDatabase(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("database")
	s.proposeAndRespond(w, storage.Command{Op: "create_db", Database: db})
}

func (s *ClusterServer) handleDropDatabase(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("database")
	s.proposeAndRespond(w, storage.Command{Op: "drop_db", Database: db})
}

func (s *ClusterServer) handleCreateTable(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("database")
	table := r.PathValue("table")
	s.proposeAndRespond(w, storage.Command{Op: "create_table", Database: db, Table: table})
}

func (s *ClusterServer) handleDropTable(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("database")
	table := r.PathValue("table")
	s.proposeAndRespond(w, storage.Command{Op: "drop_table", Database: db, Table: table})
}

func (s *ClusterServer) handlePut(w http.ResponseWriter, r *http.Request) {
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

	cmd := storage.Command{
		Op: "put", Database: db, Table: table, Key: key, Value: body,
	}

	// Conditional write: ?if-version=N
	if v := r.URL.Query().Get("if-version"); v != "" {
		ver, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid if-version value")
			return
		}
		cmd.IfVersion = &ver
	}

	s.proposeAndRespond(w, cmd)
}

func (s *ClusterServer) handleDelete(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("database")
	table := r.PathValue("table")
	key := r.PathValue("key")

	cmd := storage.Command{Op: "delete", Database: db, Table: table, Key: key}

	// Conditional delete: ?if-version=N
	if v := r.URL.Query().Get("if-version"); v != "" {
		ver, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid if-version value")
			return
		}
		cmd.IfVersion = &ver
	}

	s.proposeAndRespond(w, cmd)
}

// proposeAndRespond submits via Raft and waits for commit.
func (s *ClusterServer) proposeAndRespond(w http.ResponseWriter, cmd storage.Command) {
	// Must be leader
	if !s.node.IsLeader() {
		leaderAddr := s.node.LeaderAddr()
		if leaderAddr != "" {
			writeJSON(w, http.StatusTemporaryRedirect, map[string]interface{}{
				"ok":     false,
				"error":  "not leader",
				"leader": leaderAddr,
			})
		} else {
			writeError(w, http.StatusServiceUnavailable, "no leader elected")
		}
		return
	}

	cmdBytes, err := json.Marshal(cmd)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "marshal error")
		return
	}

	// Propose to Raft (appends to log + triggers replication)
	index, commitCh := s.node.Propose(cmdBytes)

	// Wait for commit
	select {
	case committed := <-commitCh:
		if !committed {
			writeError(w, http.StatusInternalServerError, "proposal failed")
			return
		}
	case <-time.After(5 * time.Second):
		writeError(w, http.StatusGatewayTimeout, "commit timeout")
		return
	}

	// Apply already happened via applyFn callback, return success
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"ok":    true,
		"index": index,
	})
}

// --- Read handlers ---

func (s *ClusterServer) handleListDatabases(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("consistency") == "strong" && !s.node.IsLeader() {
		s.redirectToLeader(w, r)
		return
	}
	writeJSON(w, http.StatusOK, s.sm.ListDatabases())
}

func (s *ClusterServer) handleListTables(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("consistency") == "strong" && !s.node.IsLeader() {
		s.redirectToLeader(w, r)
		return
	}
	db := r.PathValue("database")
	tables, err := s.sm.ListTables(db)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, tables)
}

func (s *ClusterServer) handleListKeys(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("consistency") == "strong" && !s.node.IsLeader() {
		s.redirectToLeader(w, r)
		return
	}
	db := r.PathValue("database")
	table := r.PathValue("table")
	keys, err := s.sm.ListKeys(db, table)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, keys)
}

func (s *ClusterServer) redirectToLeader(w http.ResponseWriter, r *http.Request) {
	leaderAddr := s.node.LeaderAddr()
	if leaderAddr != "" {
		target := fmt.Sprintf("http://%s%s", leaderAddr, r.URL.RequestURI())
		http.Redirect(w, r, target, http.StatusTemporaryRedirect)
	} else {
		writeError(w, http.StatusServiceUnavailable, "no leader elected")
	}
}

func (s *ClusterServer) handleGet(w http.ResponseWriter, r *http.Request) {
	db := r.PathValue("database")
	table := r.PathValue("table")
	key := r.PathValue("key")

	// Strong consistency: redirect to leader
	if r.URL.Query().Get("consistency") == "strong" {
		if !s.node.IsLeader() {
			leaderAddr := s.node.LeaderAddr()
			if leaderAddr != "" {
				http.Redirect(w, r, fmt.Sprintf("http://%s%s?consistency=strong", leaderAddr, r.URL.Path), http.StatusTemporaryRedirect)
			} else {
				writeError(w, http.StatusServiceUnavailable, "no leader elected")
			}
			return
		}
	}

	// MVCC snapshot read: ?at=N
	if v := r.URL.Query().Get("at"); v != "" {
		ver, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid 'at' version")
			return
		}
		version, err := s.sm.GetAt(db, table, key, ver)
		if err != nil {
			writeError(w, http.StatusNotFound, err.Error())
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Version", strconv.FormatUint(version.Index, 10))
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"value":   json.RawMessage(version.Value),
			"version": version.Index,
		})
		return
	}

	// Default: read latest from local state machine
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
	w.Header().Set("X-Version", strconv.FormatUint(doc.LatestVersion(), 10))
	w.Header().Set("ETag", fmt.Sprintf("\"%d\"", doc.LatestVersion()))
	w.Header().Set("X-Consistency", "eventual")
	if s.node.IsLeader() {
		w.Header().Set("X-Consistency", "strong")
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"value":      json.RawMessage(doc.Current.Value),
		"version":    doc.LatestVersion(),
		"created_at": doc.CreatedAt(),
	})
}

// --- Status & debug ---

func (s *ClusterServer) handleStatus(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.node.Status())
}

func (s *ClusterServer) handleLog(w http.ResponseWriter, r *http.Request) {
	last := s.log.LastIndex()
	limit := uint64(25)
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil && n > 0 {
			limit = n
		}
	}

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
		"entries": entries,
		"total":   last,
		"showing": fmt.Sprintf("%d-%d", from, to),
	})
}
