package cluster

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func clusterConfig(t *testing.T, i int) Config {
	t.Helper()
	return Config{
		DataFile:           filepath.Join(t.TempDir(), fmt.Sprintf("n%d.json", i)),
		HeartbeatInterval:  25 * time.Millisecond,
		ElectionTimeoutMin: 80 * time.Millisecond,
		ElectionTimeoutMax: 160 * time.Millisecond,
		ClientTimeout:      80 * time.Millisecond,
		FailureAfter:       400 * time.Millisecond,
	}
}

type testCluster struct {
	nodes   []*Node
	servers []*httptest.Server
}

func startCluster(t *testing.T, size int) *testCluster {
	t.Helper()
	c := &testCluster{
		nodes:   make([]*Node, size),
		servers: make([]*httptest.Server, size),
	}
	urls := make([]string, size)
	for i := 0; i < size; i++ {
		c.nodes[i] = NewNode(clusterConfig(t, i))
		c.servers[i] = httptest.NewServer(c.nodes[i].Handler())
		urls[i] = c.servers[i].URL
		c.nodes[i].URL = urls[i]
	}
	for i := range c.nodes {
		c.nodes[i].seeds = append([]string(nil), urls...)
		c.nodes[i].Start()
	}
	t.Cleanup(func() {
		for i := range c.nodes {
			c.nodes[i].Stop()
			c.servers[i].Close()
		}
	})
	return c
}

func waitForLeader(t *testing.T, nodes []*Node) *Node {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var leaders []*Node
		for _, n := range nodes {
			if n.Role() == RoleLeader {
				leaders = append(leaders, n)
			}
		}
		if len(leaders) == 1 {
			id := leaders[0].URL
			agreed := 0
			for _, n := range nodes {
				if n.Leader() == id {
					agreed++
				}
			}
			if agreed == len(nodes) {
				return leaders[0]
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	for i, n := range nodes {
		t.Logf("node %d url=%s role=%s leader=%s term=%d members=%v", i, n.URL, n.Role(), n.Leader(), n.Term(), n.MemberURLs())
	}
	t.Fatal("cluster did not elect a stable leader")
	return nil
}

func TestClusterElectsSingleLeader(t *testing.T) {
	c := startCluster(t, 3)
	leader := waitForLeader(t, c.nodes)
	if leader.Role() != RoleLeader {
		t.Fatalf("leader role = %s", leader.Role())
	}
}

func TestClusterWriteOnLeaderAndReadOnFollower(t *testing.T) {
	c := startCluster(t, 3)
	leader := waitForLeader(t, c.nodes)

	resp, err := http.Get(leader.URL + "/put?key=a&value=1")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT status = %d body=%s", resp.StatusCode, body)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		ok := 0
		for _, n := range c.nodes {
			if v, found := n.store.Get("a"); found && v == "1" {
				ok++
			}
		}
		if ok == len(c.nodes) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("followers did not receive replicated value")
}

func TestClusterFailoverElectsNewLeader(t *testing.T) {
	c := startCluster(t, 3)
	leader := waitForLeader(t, c.nodes)
	old := leader.URL

	for i, n := range c.nodes {
		if n == leader {
			n.Stop()
			c.servers[i].Close()
			break
		}
	}

	var remaining []*Node
	for _, n := range c.nodes {
		if n.URL != old {
			remaining = append(remaining, n)
		}
	}
	newLeader := waitForLeader(t, remaining)
	if newLeader.URL == old {
		t.Fatal("old leader still reported after stop")
	}

	resp, err := http.Get(newLeader.URL + "/put?key=failover&value=ok")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT after failover status = %d", resp.StatusCode)
	}
}

func TestJoinAddsMemberAndGetsLeader(t *testing.T) {
	c := startCluster(t, 2)
	leader := waitForLeader(t, c.nodes)

	cfg := clusterConfig(t, 9)
	cfg.Seeds = []string{leader.URL}
	joiner := NewNode(cfg)
	srv := httptest.NewServer(joiner.Handler())
	t.Cleanup(func() {
		joiner.Stop()
		srv.Close()
	})
	joiner.URL = srv.URL
	joiner.Start()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if joiner.Leader() == leader.URL {
			found := false
			for _, u := range leader.MemberURLs() {
				if u == joiner.URL {
					found = true
				}
			}
			if found {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("join failed joiner leader=%s members=%v leader members=%v", joiner.Leader(), joiner.MemberURLs(), leader.MemberURLs())
}

func TestClusterJSON(t *testing.T) {
	c := startCluster(t, 1)
	leader := waitForLeader(t, c.nodes)
	resp, err := http.Get(leader.URL + "/cluster")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var view ClusterView
	if err := json.NewDecoder(resp.Body).Decode(&view); err != nil {
		t.Fatal(err)
	}
	if view.Role != RoleLeader {
		t.Fatalf("cluster role = %s", view.Role)
	}
	if len(view.Members) != 1 {
		t.Fatalf("members = %#v", view.Members)
	}
}
