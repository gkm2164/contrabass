package raft

// --- RequestVote ---

type RequestVoteRequest struct {
	Term         uint64 `json:"term"`
	CandidateID  uint32 `json:"candidate_id"`
	LastLogIndex uint64 `json:"last_log_index"`
	LastLogTerm  uint64 `json:"last_log_term"`
}

type RequestVoteResponse struct {
	Term        uint64 `json:"term"`
	VoteGranted bool   `json:"vote_granted"`
}

// --- Heartbeat ---

type HeartbeatRequest struct {
	Term         uint64 `json:"term"`
	LeaderID     uint32 `json:"leader_id"`
	LeaderCommit uint64 `json:"leader_commit"`
}

type HeartbeatResponse struct {
	Term    uint64 `json:"term"`
	Success bool   `json:"success"`
}

// --- AppendEntries ---

type AppendEntriesRequest struct {
	Term         uint64     `json:"term"`
	LeaderID     uint32     `json:"leader_id"`
	PrevLogIndex uint64     `json:"prev_log_index"`
	PrevLogTerm  uint64     `json:"prev_log_term"`
	Entries      []LogEntry `json:"entries"`
	LeaderCommit uint64     `json:"leader_commit"`
}

type AppendEntriesResponse struct {
	Term         uint64 `json:"term"`
	Success      bool   `json:"success"`
	LastLogIndex uint64 `json:"last_log_index"` // hint for fast catch-up
}

// --- Transport interface ---

// Transport defines how nodes communicate.
type Transport interface {
	RequestVote(addr string, req RequestVoteRequest) (RequestVoteResponse, error)
	Heartbeat(addr string, req HeartbeatRequest) (HeartbeatResponse, error)
	AppendEntries(addr string, req AppendEntriesRequest) (AppendEntriesResponse, error)
}
