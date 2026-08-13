package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"

	"github.com/gyeongm/contrabass/raft"
	"github.com/gyeongm/contrabass/storage"
)

func main() {
	port := flag.Int("port", 3000, "Blog server port")
	dataDir := flag.String("data", "./blog-data", "Data directory for persistence")
	flag.Parse()

	fmt.Println("=== Contrabass Blog ===")
	fmt.Printf("Data: %s\n", *dataDir)

	// --- Bootstrap embedded contrabass ---
	log := raft.NewLog()
	sm := storage.NewStateMachine()

	// WAL
	wal, err := storage.NewWAL(*dataDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "WAL error: %v\n", err)
		os.Exit(1)
	}
	defer wal.Close()

	// Recovery
	entries, err := wal.ReadAll()
	if err != nil {
		fmt.Fprintf(os.Stderr, "WAL read error: %v\n", err)
		os.Exit(1)
	}
	if len(entries) > 0 {
		fmt.Printf("Recovering: replaying %d entries...\n", len(entries))
		for _, entry := range entries {
			log.AppendEntry(entry)
			var cmd storage.Command
			if err := json.Unmarshal(entry.Command, &cmd); err == nil {
				sm.Apply(cmd, entry.Index)
			}
		}
		fmt.Printf("Recovery complete. %d entries replayed.\n", len(entries))
	}

	// --- Initialize blog schema ---
	initBlogSchema(log, sm, wal)

	// --- Setup blog server ---
	blog := NewBlogServer(log, sm, wal)

	mux := http.NewServeMux()

	// Posts
	mux.HandleFunc("GET /api/posts", blog.handleListPosts)
	mux.HandleFunc("GET /api/posts/{slug}", blog.handleGetPost)
	mux.HandleFunc("POST /api/posts", blog.handleCreatePost)
	mux.HandleFunc("PUT /api/posts/{slug}", blog.handleUpdatePost)
	mux.HandleFunc("DELETE /api/posts/{slug}", blog.handleDeletePost)

	// Comments
	mux.HandleFunc("GET /api/posts/{slug}/comments", blog.handleListComments)
	mux.HandleFunc("POST /api/posts/{slug}/comments", blog.handleCreateComment)

	// Status
	mux.HandleFunc("GET /api/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]interface{}{
			"service":    "contrabass-blog",
			"log_length": log.LastIndex(),
			"posts":      countKeys(sm, "blog", "posts"),
			"comments":   countKeys(sm, "blog", "comments"),
		})
	})

	// Journal (debugging)
	mux.HandleFunc("GET /api/journal", func(w http.ResponseWriter, r *http.Request) {
		last := log.LastIndex()
		from := uint64(1)
		if last > 25 {
			from = last - 24
		}
		entries := log.Slice(from, last)
		writeJSON(w, 200, map[string]interface{}{
			"entries": entries,
			"total":   last,
		})
	})

	// Static files (frontend)
	staticDir := filepath.Join(getExeDir(), "static")
	mux.Handle("GET /", http.FileServer(http.Dir(staticDir)))

	addr := fmt.Sprintf(":%d", *port)
	fmt.Printf("Blog listening on http://localhost%s\n", addr)
	fmt.Println("  GET  /api/posts")
	fmt.Println("  POST /api/posts")
	fmt.Println("  GET  /api/posts/:slug")
	fmt.Println("  GET  /api/journal")
	if err := http.ListenAndServe(addr, mux); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

// initBlogSchema creates the blog database and tables if they don't exist.
func initBlogSchema(log *raft.Log, sm *storage.StateMachine, wal *storage.WAL) {
	// Check if blog DB already exists
	dbs := sm.ListDatabases()
	for _, db := range dbs {
		if db == "blog" {
			return // already initialized
		}
	}

	fmt.Println("Initializing blog schema...")
	cmds := []storage.Command{
		{Op: "create_db", Database: "blog"},
		{Op: "create_table", Database: "blog", Table: "posts"},
		{Op: "create_table", Database: "blog", Table: "comments"},
		{Op: "create_table", Database: "blog", Table: "authors"},
	}

	for _, cmd := range cmds {
		cmdBytes, _ := json.Marshal(cmd)
		entry := log.Append(cmdBytes)
		if wal != nil {
			wal.Append(entry)
		}
		sm.Apply(cmd, entry.Index)
	}
	fmt.Println("Blog schema ready (blog/posts, blog/comments, blog/authors)")
}

func countKeys(sm *storage.StateMachine, db, table string) int {
	keys, err := sm.ListKeys(db, table)
	if err != nil {
		return 0
	}
	return len(keys)
}

func getExeDir() string {
	exe, err := os.Executable()
	if err != nil {
		return "."
	}
	return filepath.Dir(exe)
}
