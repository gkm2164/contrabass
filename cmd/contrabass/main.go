package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"

	"github.com/gyeongm/contrabass/api"
	"github.com/gyeongm/contrabass/raft"
	"github.com/gyeongm/contrabass/storage"
)

func main() {
	port := flag.Int("port", 8080, "HTTP API port")
	nodeID := flag.Int("id", 1, "Node ID")
	peersFlag := flag.String("peers", "", "Comma-separated peer addresses (id:host:port)")
	dataDir := flag.String("data", "", "Data directory for persistence (empty = in-memory only)")
	snapThresholdFlag := flag.Int("snapshot-threshold", 1000, "Create snapshot every N log entries")
	flag.Parse()

	fmt.Println("=== Contrabass ===")

	log := raft.NewLog()
	sm := storage.NewStateMachine()

	// --- Persistence setup ---
	var wal *storage.WAL
	var metaStore *storage.MetaStore
	var snapMgr *storage.SnapshotManager
	snapshotThreshold := uint64(*snapThresholdFlag) // snapshot every N entries

	if *dataDir != "" {
		fmt.Printf("Data directory: %s\n", *dataDir)

		// Initialize Snapshot Manager
		var err error
		snapMgr, err = storage.NewSnapshotManager(*dataDir)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error opening snapshot manager: %v\n", err)
			os.Exit(1)
		}

		// Initialize WAL
		wal, err = storage.NewWAL(*dataDir)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error opening WAL: %v\n", err)
			os.Exit(1)
		}
		defer wal.Close()

		// Initialize MetaStore
		metaStore, err = storage.NewMetaStore(*dataDir)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error opening meta store: %v\n", err)
			os.Exit(1)
		}

		// --- Recovery: load snapshot first, then replay WAL ---
		snapData, err := snapMgr.LoadLatest()
		if err != nil {
			fmt.Fprintf(os.Stderr, "error loading snapshot: %v\n", err)
			os.Exit(1)
		}

		var snapshotLastIndex uint64
		if snapData != nil {
			fmt.Printf("Restoring snapshot (index %d, term %d)...\n",
				snapData.Meta.LastIncludedIndex, snapData.Meta.LastIncludedTerm)
			snapMgr.Restore(sm, snapData)
			snapshotLastIndex = snapData.Meta.LastIncludedIndex
			// Set log index to snapshot point
			log.SetStartIndex(snapshotLastIndex)
			fmt.Printf("Snapshot restored. State at index %d\n", snapshotLastIndex)
		}

		// Replay WAL (only entries after snapshot)
		entries, err := wal.ReadAll()
		if err != nil {
			fmt.Fprintf(os.Stderr, "error reading WAL: %v\n", err)
			os.Exit(1)
		}
		replayCount := 0
		for _, entry := range entries {
			if entry.Index <= snapshotLastIndex {
				continue // already in snapshot
			}
			log.AppendEntry(entry)
			var cmd storage.Command
			if err := json.Unmarshal(entry.Command, &cmd); err == nil {
				sm.Apply(cmd, entry.Index)
			}
			replayCount++
		}
		if replayCount > 0 {
			fmt.Printf("Replayed %d WAL entries (after snapshot). Last index: %d\n", replayCount, log.LastIndex())
		} else if snapData != nil {
			fmt.Printf("No WAL entries to replay after snapshot.\n")
		}
	} else {
		fmt.Println("Mode: in-memory (no persistence)")
	}

	// Parse peers
	peers := parsePeers(*peersFlag)

	if len(peers) == 0 {
		// Standalone mode
		fmt.Println("Mode: standalone (no Raft)")
		server := api.NewServer(log, sm)
		// Wrap with WAL if available
		if wal != nil {
			server.SetWAL(wal)
		}
		if snapMgr != nil {
			lastSnapIdx := uint64(0)
			if meta := snapMgr.LatestMeta(); meta != nil {
				lastSnapIdx = meta.LastIncludedIndex
			}
			server.SetSnapshotManager(snapMgr, lastSnapIdx)
			server.SetSnapshotThreshold(snapshotThreshold)
		}
		if err := server.Start(*port); err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(1)
		}
	} else {
		// Cluster mode
		fmt.Printf("Mode: cluster (node-%d, %d peers)\n", *nodeID, len(peers))

		transport := raft.NewHTTPTransport()
		cfg := raft.Config{
			ID:    uint32(*nodeID),
			Peers: peers,
		}

		applyFn := func(entry raft.LogEntry) {
			// Persist to WAL
			if wal != nil {
				wal.Append(entry)
			}
			// Apply to state machine
			var cmd storage.Command
			if err := json.Unmarshal(entry.Command, &cmd); err != nil {
				return
			}
			sm.Apply(cmd, entry.Index)
		}

		node := raft.NewRaftNode(cfg, log, transport, applyFn)

		// Restore meta if available
		if metaStore != nil {
			meta, err := metaStore.Load()
			if err == nil && meta.CurrentTerm > 0 {
				fmt.Printf("Restored meta: term=%d\n", meta.CurrentTerm)
				node.RestoreMeta(meta.CurrentTerm, meta.VotedFor)
			}
			// Set meta persistence callback
			node.SetMetaPersist(func(term uint64, votedFor *uint32) {
				metaStore.Save(storage.Meta{CurrentTerm: term, VotedFor: votedFor})
			})
		}

		// Setup HTTP mux
		mux := http.NewServeMux()
		raft.RegisterRaftHandlers(mux, node)

		apiServer := api.NewClusterServer(log, sm, node)
		apiServer.RegisterHandlers(mux)

		// Start Raft
		node.Start()
		defer node.Stop()

		addr := fmt.Sprintf(":%d", *port)
		fmt.Printf("Listening on %s\n", addr)
		if err := http.ListenAndServe(addr, mux); err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(1)
		}
	}
}

func parsePeers(s string) []raft.PeerConfig {
	if s == "" {
		return nil
	}
	var peers []raft.PeerConfig
	for _, p := range strings.Split(s, ",") {
		parts := strings.SplitN(p, ":", 3)
		if len(parts) < 2 {
			continue
		}
		id, err := strconv.Atoi(parts[0])
		if err != nil {
			continue
		}
		var addr string
		if len(parts) == 3 {
			addr = parts[1] + ":" + parts[2]
		} else {
			addr = parts[1]
		}
		peers = append(peers, raft.PeerConfig{ID: uint32(id), Addr: addr})
	}
	return peers
}
