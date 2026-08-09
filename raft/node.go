package raft

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// Role represents the Raft node's current role.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "unknown"
	}
}

// Config holds node configuration.
type Config struct {
	ID    uint32
	Peers []PeerConfig
}

// PeerConfig holds a peer's connection info.
type PeerConfig struct {
	ID   uint32
	Addr string // host:port for Raft RPC
}

// RaftNode is the core Raft state machine.
type RaftNode struct {
	mu sync.Mutex

	// Config
	id    uint32
	peers []PeerConfig

	// Persistent state
	currentTerm uint64
	votedFor    *uint32
	log         *Log

	// Volatile state
	role        Role
	commitIndex uint64
	lastApplied uint64
	leaderID    *uint32

	// Leader-only state
	nextIndex  map[uint32]uint64
	matchIndex map[uint32]uint64

	// Timers
	electionTimer  *time.Timer
	heartbeatTimer *time.Ticker

	// Transport
	transport Transport

	// Apply callback
	applyFn func(entry LogEntry)

	// Meta persistence callback
	metaPersist func(term uint64, votedFor *uint32)

	// Channels
	stopCh chan struct{}

	// Logger
	logger func(format string, args ...interface{})
}

// NewRaftNode creates a new Raft node.
func NewRaftNode(cfg Config, log *Log, transport Transport, applyFn func(LogEntry)) *RaftNode {
	n := &RaftNode{
		id:          cfg.ID,
		peers:       cfg.Peers,
		currentTerm: 0,
		votedFor:    nil,
		log:         log,
		role:        Follower,
		commitIndex: 0,
		lastApplied: 0,
		nextIndex:   make(map[uint32]uint64),
		matchIndex:  make(map[uint32]uint64),
		transport:   transport,
		applyFn:     applyFn,
		stopCh:      make(chan struct{}),
		logger: func(format string, args ...interface{}) {
			fmt.Printf("[node-%d] "+format+"\n", append([]interface{}{cfg.ID}, args...)...)
		},
	}
	return n
}

// Start begins the Raft event loop.
func (n *RaftNode) Start() {
	n.mu.Lock()
	n.resetElectionTimer()
	n.mu.Unlock()

	go n.run()
	n.logger("started as follower")
}

// Stop shuts down the node.
func (n *RaftNode) Stop() {
	close(n.stopCh)
	n.mu.Lock()
	if n.electionTimer != nil {
		n.electionTimer.Stop()
	}
	if n.heartbeatTimer != nil {
		n.heartbeatTimer.Stop()
	}
	n.mu.Unlock()
}

// --- Main event loop ---

func (n *RaftNode) run() {
	ticker := time.NewTicker(10 * time.Millisecond) // check loop
	defer ticker.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.tick()
		}
	}
}

func (n *RaftNode) tick() {
	n.mu.Lock()
	defer n.mu.Unlock()

	switch n.role {
	case Follower:
		select {
		case <-n.electionTimer.C:
			n.logger("election timeout, becoming candidate")
			n.becomeCandidate()
			n.startElection()
		default:
		}

	case Candidate:
		select {
		case <-n.electionTimer.C:
			n.logger("election timeout (split vote), retrying")
			n.becomeCandidate()
			n.startElection()
		default:
		}

	case Leader:
		// Heartbeat on its own ticker
	}
}

// --- Election ---

func (n *RaftNode) becomeCandidate() {
	n.role = Candidate
	n.currentTerm++
	self := n.id
	n.votedFor = &self
	n.leaderID = nil
	n.resetElectionTimer()
	n.persistMeta()
	n.logger("term=%d, starting election", n.currentTerm)
}

func (n *RaftNode) startElection() {
	term := n.currentTerm
	lastIdx := n.log.LastIndex()
	var lastTerm uint64
	if entry, ok := n.log.Get(lastIdx); ok {
		lastTerm = entry.Term
	}

	votes := 1 // vote for self
	needed := (len(n.peers)+1)/2 + 1

	for _, peer := range n.peers {
		go func(p PeerConfig) {
			req := RequestVoteRequest{
				Term:         term,
				CandidateID:  n.id,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			}
			resp, err := n.transport.RequestVote(p.Addr, req)
			if err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			// Stale response
			if n.currentTerm != term || n.role != Candidate {
				return
			}

			if resp.Term > n.currentTerm {
				n.stepDown(resp.Term)
				return
			}

			if resp.VoteGranted {
				votes++
				n.logger("got vote from node-%d (%d/%d)", p.ID, votes, needed)
				if votes >= needed {
					n.becomeLeader()
				}
			}
		}(peer)
	}
}

func (n *RaftNode) becomeLeader() {
	n.role = Leader
	n.leaderID = &n.id
	n.logger("*** became LEADER for term %d ***", n.currentTerm)

	// Initialize leader state
	lastIdx := n.log.LastIndex()
	for _, p := range n.peers {
		n.nextIndex[p.ID] = lastIdx + 1
		n.matchIndex[p.ID] = 0
	}

	// Stop election timer, start heartbeat
	if n.electionTimer != nil {
		n.electionTimer.Stop()
	}
	if n.heartbeatTimer != nil {
		n.heartbeatTimer.Stop()
	}
	n.heartbeatTimer = time.NewTicker(50 * time.Millisecond)

	// Launch heartbeat loop
	go func() {
		for {
			select {
			case <-n.stopCh:
				return
			case <-n.heartbeatTimer.C:
				n.mu.Lock()
				if n.role != Leader {
					n.mu.Unlock()
					return
				}
				n.mu.Unlock()
				n.sendHeartbeats()
			}
		}
	}()

	// Send immediate heartbeat
	go n.sendHeartbeats()
}

func (n *RaftNode) stepDown(newTerm uint64) {
	n.logger("stepping down: term %d -> %d", n.currentTerm, newTerm)
	n.currentTerm = newTerm
	n.role = Follower
	n.votedFor = nil
	n.leaderID = nil
	if n.heartbeatTimer != nil {
		n.heartbeatTimer.Stop()
		n.heartbeatTimer = nil
	}
	n.persistMeta()
	n.resetElectionTimer()
}

// persistMeta saves term and votedFor to disk if callback is set.
func (n *RaftNode) persistMeta() {
	if n.metaPersist != nil {
		n.metaPersist(n.currentTerm, n.votedFor)
	}
}

// --- Heartbeat ---

func (n *RaftNode) sendHeartbeats() {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return
	}
	term := n.currentTerm
	commit := n.commitIndex
	n.mu.Unlock()

	for _, peer := range n.peers {
		go func(p PeerConfig) {
			req := HeartbeatRequest{
				Term:         term,
				LeaderID:     n.id,
				LeaderCommit: commit,
			}
			resp, err := n.transport.Heartbeat(p.Addr, req)
			if err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			if resp.Term > n.currentTerm {
				n.stepDown(resp.Term)
			}
		}(peer)
	}
}

// --- RPC Handlers ---

// HandleRequestVote processes an incoming RequestVote RPC.
func (n *RaftNode) HandleRequestVote(req RequestVoteRequest) RequestVoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	resp := RequestVoteResponse{Term: n.currentTerm, VoteGranted: false}

	if req.Term < n.currentTerm {
		return resp
	}

	if req.Term > n.currentTerm {
		n.stepDown(req.Term)
		resp.Term = n.currentTerm
	}

	// Check if we can vote for this candidate
	if n.votedFor == nil || *n.votedFor == req.CandidateID {
		// Check log is at least as up-to-date
		lastIdx := n.log.LastIndex()
		var lastTerm uint64
		if entry, ok := n.log.Get(lastIdx); ok {
			lastTerm = entry.Term
		}

		if req.LastLogTerm > lastTerm || (req.LastLogTerm == lastTerm && req.LastLogIndex >= lastIdx) {
			n.votedFor = &req.CandidateID
			resp.VoteGranted = true
			n.persistMeta()
			n.resetElectionTimer()
			n.logger("voted for node-%d (term=%d)", req.CandidateID, n.currentTerm)
		}
	}

	return resp
}

// HandleHeartbeat processes an incoming Heartbeat RPC.
func (n *RaftNode) HandleHeartbeat(req HeartbeatRequest) HeartbeatResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	resp := HeartbeatResponse{Term: n.currentTerm, Success: false}

	if req.Term < n.currentTerm {
		return resp
	}

	if req.Term > n.currentTerm {
		n.stepDown(req.Term)
	} else if n.role == Candidate {
		// Valid leader exists, step down
		n.role = Follower
		if n.heartbeatTimer != nil {
			n.heartbeatTimer.Stop()
			n.heartbeatTimer = nil
		}
	}

	n.leaderID = &req.LeaderID
	n.resetElectionTimer()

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
	return resp
}

// --- Apply committed entries ---

func (n *RaftNode) applyCommitted() {
	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		if entry, ok := n.log.Get(n.lastApplied); ok {
			if n.applyFn != nil {
				n.applyFn(entry)
			}
		}
	}
}

// --- Timer helpers ---

func (n *RaftNode) resetElectionTimer() {
	if n.electionTimer != nil {
		n.electionTimer.Stop()
	}
	timeout := time.Duration(150+rand.Intn(150)) * time.Millisecond
	n.electionTimer = time.NewTimer(timeout)
}

// --- Public getters ---

// RestoreMeta restores persistent state from disk (called before Start).
func (n *RaftNode) RestoreMeta(term uint64, votedFor *uint32) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.currentTerm = term
	n.votedFor = votedFor
}

// SetMetaPersist sets a callback to persist meta on term/vote changes.
func (n *RaftNode) SetMetaPersist(fn func(term uint64, votedFor *uint32)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.metaPersist = fn
}

// Status returns the node's current state.
func (n *RaftNode) Status() map[string]interface{} {
	n.mu.Lock()
	defer n.mu.Unlock()

	status := map[string]interface{}{
		"id":           n.id,
		"role":         n.role.String(),
		"term":         n.currentTerm,
		"log_length":   n.log.Len(),
		"commit_index": n.commitIndex,
		"last_applied": n.lastApplied,
	}
	if n.leaderID != nil {
		status["leader_id"] = *n.leaderID
	}
	return status
}

// IsLeader returns true if this node is the current leader.
func (n *RaftNode) IsLeader() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role == Leader
}

// LeaderAddr returns the leader's address (empty if unknown).
func (n *RaftNode) LeaderAddr() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.leaderID == nil {
		return ""
	}
	for _, p := range n.peers {
		if p.ID == *n.leaderID {
			return p.Addr
		}
	}
	return ""
}
