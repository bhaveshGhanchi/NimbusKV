package cluster

import (
	"bytes"
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"time"
)

type VoteRequest struct {
	Term        int64  `json:"term"`
	CandidateID string `json:"candidateId"`
}

type VoteResponse struct {
	Term        int64 `json:"term"`
	VoteGranted bool  `json:"voteGranted"`
}

type HeartbeatRequest struct {
	Term     int64    `json:"term"`
	LeaderID string   `json:"leaderId"`
	Members  []string `json:"members"`
}

type HeartbeatResponse struct {
	Term    int64 `json:"term"`
	Success bool  `json:"success"`
}

func (n *Node) startElection() {
	n.mu.Lock()
	if n.role == RoleLeader {
		n.mu.Unlock()
		return
	}
	n.role = RoleCandidate
	n.currentTerm++
	n.votedFor = n.URL
	n.leaderURL = ""
	term := n.currentTerm
	candidate := n.URL
	members := n.memberURLsLocked()
	n.resetElectionTimeoutLocked()
	n.mu.Unlock()

	log.Printf("%s starting election for term %d", candidate, term)

	var (
		votes int64 = 1
		wg    sync.WaitGroup
		mu    sync.Mutex
	)
	for _, peer := range members {
		if peer == candidate {
			continue
		}
		wg.Add(1)
		go func(peer string) {
			defer wg.Done()
			granted, remoteTerm := n.requestVote(peer, term, candidate)
			if remoteTerm > term {
				n.mu.Lock()
				if remoteTerm > n.currentTerm {
					n.becomeFollowerLocked(remoteTerm, "")
				}
				n.mu.Unlock()
				return
			}
			if granted {
				mu.Lock()
				votes++
				mu.Unlock()
			}
		}(peer)
	}
	wg.Wait()

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != RoleCandidate || n.currentTerm != term {
		return
	}
	needed := QuorumSize(len(members))
	if int(votes) >= needed {
		n.role = RoleLeader
		n.leaderURL = n.URL
		log.Printf("%s became leader for term %d with %d/%d votes", n.URL, term, votes, len(members))
	}
}

func (n *Node) requestVote(peer string, term int64, candidate string) (bool, int64) {
	body, _ := json.Marshal(VoteRequest{Term: term, CandidateID: candidate})
	resp, err := n.client.Post(peer+"/vote", "application/json", bytes.NewReader(body))
	if err != nil {
		return false, 0
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, 0
	}
	var vr VoteResponse
	if err := json.NewDecoder(resp.Body).Decode(&vr); err != nil {
		return false, 0
	}
	return vr.VoteGranted, vr.Term
}

func (n *Node) handleVote(w http.ResponseWriter, r *http.Request) {
	var req VoteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid vote request", http.StatusBadRequest)
		return
	}

	n.mu.Lock()
	if req.Term > n.currentTerm {
		n.becomeFollowerLocked(req.Term, "")
	}
	granted := false
	if req.Term == n.currentTerm && req.CandidateID != "" && (n.votedFor == "" || n.votedFor == req.CandidateID) {
		n.votedFor = req.CandidateID
		granted = true
		n.resetElectionTimeoutLocked()
	}
	term := n.currentTerm
	n.mu.Unlock()

	if granted {
		select {
		case n.resetCh <- struct{}{}:
		default:
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(VoteResponse{Term: term, VoteGranted: granted})
}

func (n *Node) broadcastHeartbeat() {
	n.mu.Lock()
	if n.role != RoleLeader {
		n.mu.Unlock()
		return
	}
	req := HeartbeatRequest{
		Term:     n.currentTerm,
		LeaderID: n.URL,
		Members:  n.memberURLsLocked(),
	}
	members := append([]string(nil), req.Members...)
	self := n.URL
	failureAfter := n.cfg.FailureAfter
	n.mu.Unlock()

	now := time.Now().UnixNano()
	var wg sync.WaitGroup
	for _, peer := range members {
		if peer == self {
			continue
		}
		wg.Add(1)
		go func(peer string) {
			defer wg.Done()
			ok, remoteTerm := n.sendHeartbeat(peer, req)
			n.mu.Lock()
			defer n.mu.Unlock()
			if remoteTerm > n.currentTerm {
				n.becomeFollowerLocked(remoteTerm, "")
				return
			}
			m := n.members[peer]
			if m == nil {
				return
			}
			if ok {
				m.Alive = true
				m.LastSeen = now
				return
			}
			if m.LastSeen > 0 && now-m.LastSeen > failureAfter.Nanoseconds() {
				m.Alive = false
			}
		}(peer)
	}
	wg.Wait()
}

func (n *Node) sendHeartbeat(peer string, req HeartbeatRequest) (bool, int64) {
	body, _ := json.Marshal(req)
	resp, err := n.client.Post(peer+"/heartbeat", "application/json", bytes.NewReader(body))
	if err != nil {
		return false, 0
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, 0
	}
	var hr HeartbeatResponse
	if err := json.NewDecoder(resp.Body).Decode(&hr); err != nil {
		return false, 0
	}
	return hr.Success, hr.Term
}

func (n *Node) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	var req HeartbeatRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid heartbeat", http.StatusBadRequest)
		return
	}

	n.mu.Lock()
	if req.Term < n.currentTerm {
		term := n.currentTerm
		n.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(HeartbeatResponse{Term: term, Success: false})
		return
	}

	prevLeader := n.leaderURL
	n.becomeFollowerLocked(req.Term, req.LeaderID)
	n.adoptMembersLocked(req.Members)
	if m := n.members[req.LeaderID]; m != nil {
		m.Alive = true
		m.LastSeen = time.Now().UnixNano()
	}
	leader := n.leaderURL
	n.mu.Unlock()

	select {
	case n.resetCh <- struct{}{}:
	default:
	}

	if prevLeader != leader && leader != "" && leader != n.URL {
		go n.syncFromPeer(leader)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(HeartbeatResponse{Term: req.Term, Success: true})
}
