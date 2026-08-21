package cluster

import (
	"encoding/json"
	"net/http"
	"net/url"
	"sort"
	"time"
)

type JoinResponse struct {
	Members []string `json:"members"`
	Leader  string   `json:"leader"`
	Term    int64    `json:"term"`
}

type ClusterView struct {
	Self    string   `json:"self"`
	Role    Role     `json:"role"`
	Term    int64    `json:"term"`
	Leader  string   `json:"leader"`
	Members []Member `json:"members"`
}

func (n *Node) addMemberLocked(memberURL string) {
	if memberURL == "" {
		return
	}
	if _, ok := n.members[memberURL]; ok {
		return
	}
	n.members[memberURL] = &Member{
		URL:      memberURL,
		Alive:    true,
		LastSeen: time.Now().UnixNano(),
	}
}

func (n *Node) memberURLsLocked() []string {
	urls := make([]string, 0, len(n.members))
	for u := range n.members {
		urls = append(urls, u)
	}
	sort.Strings(urls)
	return urls
}

func (n *Node) adoptMembersLocked(urls []string) {
	next := make(map[string]*Member, len(urls)+1)
	now := time.Now().UnixNano()
	for _, u := range urls {
		if u == "" {
			continue
		}
		if existing, ok := n.members[u]; ok {
			next[u] = existing
			continue
		}
		next[u] = &Member{URL: u, Alive: true, LastSeen: now}
	}
	if n.URL != "" {
		if existing, ok := n.members[n.URL]; ok {
			next[n.URL] = existing
		} else if _, ok := next[n.URL]; !ok {
			next[n.URL] = &Member{URL: n.URL, Alive: true, LastSeen: now}
		}
	}
	n.members = next
}

func (n *Node) joinVia(seed string) {
	if seed == "" || n.URL == "" {
		return
	}
	target := seed + "/join?url=" + url.QueryEscape(n.URL)
	resp, err := n.client.Get(target)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return
	}
	var jr JoinResponse
	if err := json.NewDecoder(resp.Body).Decode(&jr); err != nil {
		return
	}
	n.mu.Lock()
	n.adoptMembersLocked(jr.Members)
	if jr.Term > n.currentTerm {
		n.becomeFollowerLocked(jr.Term, jr.Leader)
	} else if jr.Leader != "" {
		n.leaderURL = jr.Leader
	}
	n.mu.Unlock()
	if jr.Leader != "" && jr.Leader != n.URL {
		n.syncFromPeer(jr.Leader)
	}
}

func (n *Node) handleJoin(w http.ResponseWriter, r *http.Request) {
	memberURL := r.URL.Query().Get("url")
	if memberURL == "" {
		http.Error(w, "Missing url", http.StatusBadRequest)
		return
	}

	n.mu.Lock()
	if n.role != RoleLeader && n.leaderURL != "" && n.leaderURL != n.URL {
		leader := n.leaderURL
		n.mu.Unlock()
		http.Redirect(w, r, leader+"/join?url="+url.QueryEscape(memberURL), http.StatusTemporaryRedirect)
		return
	}
	n.addMemberLocked(memberURL)
	resp := JoinResponse{
		Members: n.memberURLsLocked(),
		Leader:  n.leaderURL,
		Term:    n.currentTerm,
	}
	n.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (n *Node) handleLeave(w http.ResponseWriter, r *http.Request) {
	memberURL := r.URL.Query().Get("url")
	if memberURL == "" {
		http.Error(w, "Missing url", http.StatusBadRequest)
		return
	}

	n.mu.Lock()
	if n.role != RoleLeader && n.leaderURL != "" && n.leaderURL != n.URL {
		leader := n.leaderURL
		n.mu.Unlock()
		http.Redirect(w, r, leader+"/leave?url="+url.QueryEscape(memberURL), http.StatusTemporaryRedirect)
		return
	}
	delete(n.members, memberURL)
	if n.URL == memberURL {
		n.role = RoleFollower
		n.leaderURL = ""
	}
	resp := JoinResponse{
		Members: n.memberURLsLocked(),
		Leader:  n.leaderURL,
		Term:    n.currentTerm,
	}
	n.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (n *Node) handleCluster(w http.ResponseWriter, r *http.Request) {
	n.mu.Lock()
	view := ClusterView{
		Self:    n.URL,
		Role:    n.role,
		Term:    n.currentTerm,
		Leader:  n.leaderURL,
		Members: make([]Member, 0, len(n.members)),
	}
	for _, u := range n.memberURLsLocked() {
		m := n.members[u]
		view.Members = append(view.Members, *m)
	}
	n.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(view)
}
