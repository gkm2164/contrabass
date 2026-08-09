package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// HTTPTransport implements Transport using JSON over HTTP.
type HTTPTransport struct {
	client *http.Client
}

// NewHTTPTransport creates a new HTTP-based transport.
func NewHTTPTransport() *HTTPTransport {
	return &HTTPTransport{
		client: &http.Client{
			Timeout: 500 * time.Millisecond,
		},
	}
}

func (t *HTTPTransport) RequestVote(addr string, req RequestVoteRequest) (RequestVoteResponse, error) {
	var resp RequestVoteResponse
	err := t.post(addr, "/raft/vote", req, &resp)
	return resp, err
}

func (t *HTTPTransport) Heartbeat(addr string, req HeartbeatRequest) (HeartbeatResponse, error) {
	var resp HeartbeatResponse
	err := t.post(addr, "/raft/heartbeat", req, &resp)
	return resp, err
}

func (t *HTTPTransport) AppendEntries(addr string, req AppendEntriesRequest) (AppendEntriesResponse, error) {
	var resp AppendEntriesResponse
	err := t.post(addr, "/raft/append", req, &resp)
	return resp, err
}

func (t *HTTPTransport) post(addr, path string, reqBody, respBody interface{}) error {
	data, err := json.Marshal(reqBody)
	if err != nil {
		return err
	}

	url := fmt.Sprintf("http://%s%s", addr, path)
	httpResp, err := t.client.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		return err
	}
	defer httpResp.Body.Close()

	if httpResp.StatusCode != http.StatusOK {
		return fmt.Errorf("RPC failed: %s", httpResp.Status)
	}

	return json.NewDecoder(httpResp.Body).Decode(respBody)
}

// --- Raft RPC HTTP Handlers ---

// RegisterRaftHandlers adds Raft RPC endpoints to a mux.
func RegisterRaftHandlers(mux *http.ServeMux, node *RaftNode) {
	mux.HandleFunc("POST /raft/vote", func(w http.ResponseWriter, r *http.Request) {
		var req RequestVoteRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		resp := node.HandleRequestVote(req)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	})

	mux.HandleFunc("POST /raft/heartbeat", func(w http.ResponseWriter, r *http.Request) {
		var req HeartbeatRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		resp := node.HandleHeartbeat(req)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	})

	mux.HandleFunc("POST /raft/append", func(w http.ResponseWriter, r *http.Request) {
		var req AppendEntriesRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		resp := node.HandleAppendEntries(req)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	})
}
