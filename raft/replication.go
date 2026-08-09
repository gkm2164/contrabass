package raft

import (
	"encoding/json"
	"sync"
)

// HandleAppendEntries processes an incoming AppendEntries RPC.
func (n *RaftNode) HandleAppendEntries(req AppendEntriesRequest) AppendEntriesResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	resp := AppendEntriesResponse{Term: n.currentTerm, Success: false, LastLogIndex: n.log.LastIndex()}

	if req.Term < n.currentTerm {
		return resp
	}

	if req.Term > n.currentTerm {
		n.stepDown(req.Term)
		resp.Term = n.currentTerm
	} else if n.role == Candidate {
		n.role = Follower
		if n.heartbeatTimer != nil {
			n.heartbeatTimer.Stop()
			n.heartbeatTimer = nil
		}
	}

	n.leaderID = &req.LeaderID
	n.resetElectionTimer()

	// Check prevLog consistency
	if req.PrevLogIndex > 0 {
		entry, exists := n.log.Get(req.PrevLogIndex)
		if !exists {
			// Don't have this entry yet
			return resp
		}
		if entry.Term != req.PrevLogTerm {
			// Conflict: truncate from here
			n.log.TruncateFrom(req.PrevLogIndex)
			resp.LastLogIndex = n.log.LastIndex()
			return resp
		}
	}

	// Append new entries
	for i, entry := range req.Entries {
		idx := req.PrevLogIndex + uint64(i) + 1
		existing, exists := n.log.Get(idx)
		if exists && existing.Term == entry.Term {
			continue // already have this entry
		}
		if exists {
			n.log.TruncateFrom(idx)
		}
		n.log.AppendEntry(entry)
	}

	// Update commitIndex
	if req.LeaderCommit > n.commitIndex {
		lastIdx := n.log.LastIndex()
		if req.LeaderCommit < lastIdx {
			n.commitIndex = req.LeaderCommit
		} else {
			n.commitIndex = lastIdx
		}
		n.applyCommitted()
	}

	resp.Success = true
	resp.LastLogIndex = n.log.LastIndex()
	return resp
}

// --- Leader replication ---

// Propose submits a command to the leader's log and replicates it.
// Returns the log index and a channel that signals when committed.
func (n *RaftNode) Propose(cmd json.RawMessage) (uint64, <-chan bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	entry := LogEntry{
		Index:   n.log.LastIndex() + 1,
		Term:    n.currentTerm,
		Command: cmd,
	}
	n.log.AppendEntry(entry)

	ch := make(chan bool, 1)
	n.registerPending(entry.Index, ch)

	// Trigger replication
	go n.replicateToAll()

	return entry.Index, ch
}

// replicateToAll sends AppendEntries to all peers.
func (n *RaftNode) replicateToAll() {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return
	}
	peers := n.peers
	n.mu.Unlock()

	var wg sync.WaitGroup
	for _, peer := range peers {
		wg.Add(1)
		go func(p PeerConfig) {
			defer wg.Done()
			n.replicateTo(p)
		}(peer)
	}
	wg.Wait()

	n.mu.Lock()
	n.maybeAdvanceCommit()
	n.mu.Unlock()
}

func (n *RaftNode) replicateTo(peer PeerConfig) {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return
	}

	nextIdx := n.nextIndex[peer.ID]
	prevIdx := nextIdx - 1
	var prevTerm uint64
	if prevIdx > 0 {
		if entry, ok := n.log.Get(prevIdx); ok {
			prevTerm = entry.Term
		}
	}

	entries := n.log.Slice(nextIdx, n.log.LastIndex())
	term := n.currentTerm
	commit := n.commitIndex
	n.mu.Unlock()

	req := AppendEntriesRequest{
		Term:         term,
		LeaderID:     n.id,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: commit,
	}

	resp, err := n.transport.AppendEntries(peer.Addr, req)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if resp.Term > n.currentTerm {
		n.stepDown(resp.Term)
		return
	}

	if n.role != Leader || n.currentTerm != term {
		return
	}

	if resp.Success {
		n.matchIndex[peer.ID] = resp.LastLogIndex
		n.nextIndex[peer.ID] = resp.LastLogIndex + 1
	} else {
		// Back off using the hint
		if resp.LastLogIndex > 0 {
			n.nextIndex[peer.ID] = resp.LastLogIndex + 1
		} else if n.nextIndex[peer.ID] > 1 {
			n.nextIndex[peer.ID]--
		}
		// Retry
		go n.replicateTo(peer)
	}
}

// maybeAdvanceCommit checks if commitIndex can be advanced.
func (n *RaftNode) maybeAdvanceCommit() {
	oldCommit := n.commitIndex

	for idx := n.commitIndex + 1; idx <= n.log.LastIndex(); idx++ {
		entry, ok := n.log.Get(idx)
		if !ok {
			break
		}
		// Only commit entries from current term
		if entry.Term != n.currentTerm {
			continue
		}

		count := 1 // leader itself
		for _, p := range n.peers {
			if n.matchIndex[p.ID] >= idx {
				count++
			}
		}

		if count >= (len(n.peers)+1)/2+1 {
			n.commitIndex = idx
		}
	}

	n.applyCommitted()
	n.notifyPending()

	// If commit advanced, send heartbeats to propagate commitIndex
	if n.commitIndex > oldCommit {
		go n.sendHeartbeats()
	}
}

// --- Pending proposals ---

var (
	pendingMu       sync.Mutex
	pendingProposals = make(map[uint64]chan bool)
)

func (n *RaftNode) registerPending(index uint64, ch chan bool) {
	pendingMu.Lock()
	pendingProposals[index] = ch
	pendingMu.Unlock()
}

func (n *RaftNode) notifyPending() {
	pendingMu.Lock()
	defer pendingMu.Unlock()

	for idx, ch := range pendingProposals {
		if idx <= n.commitIndex {
			ch <- true
			delete(pendingProposals, idx)
		}
	}
}
