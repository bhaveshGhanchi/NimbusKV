package cluster

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync/atomic"
)

func (n *Node) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/put", n.handlePut)
	mux.HandleFunc("/get", n.handleGet)
	mux.HandleFunc("/delete", n.handleDelete)
	mux.HandleFunc("/dump", n.handleDump)
	mux.HandleFunc("/health", n.handleHealth)
	mux.HandleFunc("/metrics", n.handleMetrics)
	mux.HandleFunc("/cluster", n.handleCluster)
	mux.HandleFunc("/join", n.handleJoin)
	mux.HandleFunc("/leave", n.handleLeave)
	mux.HandleFunc("/vote", n.handleVote)
	mux.HandleFunc("/heartbeat", n.handleHeartbeat)
	mux.HandleFunc("/leader", n.handleLeader)
	return mux
}

func (n *Node) requireLeader(w http.ResponseWriter, r *http.Request) bool {
	n.mu.Lock()
	role := n.role
	leader := n.leaderURL
	self := n.URL
	n.mu.Unlock()

	if role == RoleLeader {
		return true
	}
	if leader == "" || leader == self {
		http.Error(w, "no leader elected", http.StatusServiceUnavailable)
		return false
	}
	http.Redirect(w, r, leader+r.URL.RequestURI(), http.StatusTemporaryRedirect)
	return false
}

func (n *Node) handlePut(w http.ResponseWriter, r *http.Request) {
	atomic.AddInt64(&n.totalRequests, 1)
	atomic.AddInt64(&n.totalWrites, 1)
	key := r.URL.Query().Get("key")
	value := r.URL.Query().Get("value")
	replica := r.URL.Query().Get("replica")
	if key == "" || value == "" {
		http.Error(w, "Missing key or value", http.StatusBadRequest)
		return
	}
	log.Printf("PUT key=%s replica=%s", key, replica)

	if replica != "1" {
		if !n.requireLeader(w, r) {
			return
		}
		n.mu.Lock()
		needed := QuorumSize(len(n.members))
		n.mu.Unlock()
		if n.replicatePut(key, value) < needed {
			http.Error(w, "Failed to replicate to majority of peers", http.StatusServiceUnavailable)
			return
		}
	}

	n.store.Put(key, value)
	n.persistStore()

	w.WriteHeader(http.StatusOK)
	w.Write([]byte("OK"))
}

func (n *Node) handleGet(w http.ResponseWriter, r *http.Request) {
	atomic.AddInt64(&n.totalRequests, 1)
	atomic.AddInt64(&n.totalReads, 1)
	key := r.URL.Query().Get("key")
	if key == "" {
		http.Error(w, "Missing key", http.StatusBadRequest)
		return
	}

	if r.URL.Query().Get("consistent") == "1" {
		if !n.requireLeader(w, r) {
			return
		}
	}

	value, ok := n.store.Get(key)
	if !ok {
		http.Error(w, "Key not found", http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(value))
}

func (n *Node) handleDelete(w http.ResponseWriter, r *http.Request) {
	atomic.AddInt64(&n.totalRequests, 1)
	atomic.AddInt64(&n.totalDeletes, 1)
	key := r.URL.Query().Get("key")
	replica := r.URL.Query().Get("replica")
	if key == "" {
		http.Error(w, "Missing key", http.StatusBadRequest)
		return
	}
	log.Printf("DELETE key=%s replica=%s", key, replica)

	if replica != "1" {
		if !n.requireLeader(w, r) {
			return
		}
		n.mu.Lock()
		needed := QuorumSize(len(n.members))
		n.mu.Unlock()
		if n.replicateDelete(key) < needed {
			http.Error(w, "Failed to replicate delete to majority of peers", http.StatusServiceUnavailable)
			return
		}
	}

	n.store.Delete(key)
	n.persistStore()

	w.WriteHeader(http.StatusOK)
	w.Write([]byte("DELETED"))
}

func (n *Node) handleDump(w http.ResponseWriter, r *http.Request) {
	atomic.AddInt64(&n.totalRequests, 1)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(n.store.Snapshot())
}

func (n *Node) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("OK"))
}

func (n *Node) handleLeader(w http.ResponseWriter, r *http.Request) {
	n.mu.Lock()
	leader := n.leaderURL
	role := n.role
	term := n.currentTerm
	n.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"leader": leader,
		"role":   role,
		"term":   term,
	})
}

func (n *Node) handleMetrics(w http.ResponseWriter, r *http.Request) {
	n.mu.Lock()
	role := n.role
	term := n.currentTerm
	leader := n.leaderURL
	members := len(n.members)
	n.mu.Unlock()

	response := fmt.Sprintf(`Role: %s
Term: %d
Leader: %s
Members: %d
Total Requests: %d
Total Writes: %d
Total Reads: %d
Total Deletes: %d
Keys: %d
`,
		role,
		term,
		leader,
		members,
		atomic.LoadInt64(&n.totalRequests),
		atomic.LoadInt64(&n.totalWrites),
		atomic.LoadInt64(&n.totalReads),
		atomic.LoadInt64(&n.totalDeletes),
		n.store.Count(),
	)
	w.Write([]byte(response))
}
