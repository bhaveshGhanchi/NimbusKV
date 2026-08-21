package cluster

import (
	"testing"
)

func TestParsePeersAndQuorum(t *testing.T) {
	if got := ParsePeers(" http://localhost:8000, http://localhost:8001 , "); len(got) != 2 {
		t.Fatalf("ParsePeers got %#v", got)
	}
	if QuorumSize(0) != 1 {
		t.Fatalf("empty peers quorum = %d, want 1", QuorumSize(0))
	}
	if QuorumSize(3) != 2 {
		t.Fatalf("3 peers quorum = %d, want 2", QuorumSize(3))
	}
}
