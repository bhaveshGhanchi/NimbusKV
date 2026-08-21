package cluster

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"nimbusKV/internal/store"
)

func leaderNode(t *testing.T) *Node {
	t.Helper()
	n := NewNode(Config{
		URL:                "http://localhost:8000",
		DataFile:           filepath.Join(t.TempDir(), "kv.json"),
		HeartbeatInterval:  time.Hour,
		ElectionTimeoutMin: time.Hour,
		ElectionTimeoutMax: time.Hour,
		ClientTimeout:      80 * time.Millisecond,
	})
	n.mu.Lock()
	n.role = RoleLeader
	n.leaderURL = n.URL
	n.addMemberLocked(n.URL)
	n.mu.Unlock()
	return n
}

func TestHandlePutGetDelete(t *testing.T) {
	n := leaderNode(t)

	put := httptest.NewRequest(http.MethodGet, "/put?key=a&value=1", nil)
	putRec := httptest.NewRecorder()
	n.handlePut(putRec, put)
	if putRec.Code != http.StatusOK {
		t.Fatalf("PUT status = %d, body = %s", putRec.Code, putRec.Body.String())
	}

	get := httptest.NewRequest(http.MethodGet, "/get?key=a", nil)
	getRec := httptest.NewRecorder()
	n.handleGet(getRec, get)
	if getRec.Code != http.StatusOK || getRec.Body.String() != "1" {
		t.Fatalf("GET = %d %q", getRec.Code, getRec.Body.String())
	}

	del := httptest.NewRequest(http.MethodGet, "/delete?key=a", nil)
	delRec := httptest.NewRecorder()
	n.handleDelete(delRec, del)
	if delRec.Code != http.StatusOK {
		t.Fatalf("DELETE status = %d, body = %s", delRec.Code, delRec.Body.String())
	}

	get = httptest.NewRequest(http.MethodGet, "/get?key=a", nil)
	getRec = httptest.NewRecorder()
	n.handleGet(getRec, get)
	if getRec.Code != http.StatusNotFound {
		t.Fatalf("GET after delete status = %d, want 404", getRec.Code)
	}
}

func TestHandlePutRequiresKeyValue(t *testing.T) {
	n := leaderNode(t)
	req := httptest.NewRequest(http.MethodGet, "/put?key=a", nil)
	rec := httptest.NewRecorder()
	n.handlePut(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}

func TestHandleGetMissingKey(t *testing.T) {
	n := leaderNode(t)
	req := httptest.NewRequest(http.MethodGet, "/get", nil)
	rec := httptest.NewRecorder()
	n.handleGet(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/get?key=missing", nil)
	rec = httptest.NewRecorder()
	n.handleGet(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
}

func TestHandlePutReplicaSkipsQuorum(t *testing.T) {
	n := leaderNode(t)
	n.mu.Lock()
	n.addMemberLocked("http://127.0.0.1:1")
	n.mu.Unlock()

	req := httptest.NewRequest(http.MethodGet, "/put?key=a&value=1&replica=1", nil)
	rec := httptest.NewRecorder()
	n.handlePut(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("replica PUT status = %d, body = %s", rec.Code, rec.Body.String())
	}
	got, ok := n.store.Get("a")
	if !ok || got != "1" {
		t.Fatalf("store Get(a) = %q, %v", got, ok)
	}
}

func TestHandlePutMajorityFailure(t *testing.T) {
	n := leaderNode(t)
	n.mu.Lock()
	n.addMemberLocked("http://127.0.0.1:1")
	n.addMemberLocked("http://127.0.0.1:2")
	n.mu.Unlock()

	req := httptest.NewRequest(http.MethodGet, "/put?key=a&value=1", nil)
	rec := httptest.NewRecorder()
	n.handlePut(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503, body = %s", rec.Code, rec.Body.String())
	}
	if _, ok := n.store.Get("a"); ok {
		t.Fatal("failed quorum write should not commit locally")
	}
}

func TestHandlePutReplicatesToPeers(t *testing.T) {
	n := leaderNode(t)

	var gotKey, gotValue, gotReplica string
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.URL.Query().Get("key")
		gotValue = r.URL.Query().Get("value")
		gotReplica = r.URL.Query().Get("replica")
		w.WriteHeader(http.StatusOK)
		io.WriteString(w, "OK")
	}))
	defer peer.Close()

	n.mu.Lock()
	n.addMemberLocked(peer.URL)
	n.mu.Unlock()

	req := httptest.NewRequest(http.MethodGet, "/put?key=hello%20world&value=x+y", nil)
	rec := httptest.NewRecorder()
	n.handlePut(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if gotKey != "hello world" || gotValue != "x y" || gotReplica != "1" {
		t.Fatalf("peer saw key=%q value=%q replica=%q", gotKey, gotValue, gotReplica)
	}
}

func TestHandleDeleteReplicatesToPeers(t *testing.T) {
	n := leaderNode(t)
	n.store.Put("a", "1")

	var gotKey, gotReplica string
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.URL.Query().Get("key")
		gotReplica = r.URL.Query().Get("replica")
		w.WriteHeader(http.StatusOK)
		io.WriteString(w, "DELETED")
	}))
	defer peer.Close()

	n.mu.Lock()
	n.addMemberLocked(peer.URL)
	n.mu.Unlock()

	req := httptest.NewRequest(http.MethodGet, "/delete?key=a", nil)
	rec := httptest.NewRecorder()
	n.handleDelete(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if gotKey != "a" || gotReplica != "1" {
		t.Fatalf("peer saw key=%q replica=%q", gotKey, gotReplica)
	}
	if _, ok := n.store.Get("a"); ok {
		t.Fatal("key still readable after delete")
	}
}

func TestHandleDumpIncludesTombstones(t *testing.T) {
	n := leaderNode(t)
	n.store.Put("a", "1")
	n.store.Delete("a")

	req := httptest.NewRequest(http.MethodGet, "/dump", nil)
	rec := httptest.NewRecorder()
	n.handleDump(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}

	var snap map[string]store.Value
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
		t.Fatal(err)
	}
	if !snap["a"].Deleted {
		t.Fatalf("dump missing tombstone: %#v", snap["a"])
	}
}

func TestHandleHealthAndMetrics(t *testing.T) {
	n := leaderNode(t)
	n.store.Put("a", "1")

	health := httptest.NewRecorder()
	n.handleHealth(health, httptest.NewRequest(http.MethodGet, "/health", nil))
	if health.Code != http.StatusOK || health.Body.String() != "OK" {
		t.Fatalf("health = %d %q", health.Code, health.Body.String())
	}

	metrics := httptest.NewRecorder()
	n.handleMetrics(metrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := metrics.Body.String()
	for _, want := range []string{"Role: leader", "Total Requests:", "Keys: 1"} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q:\n%s", want, body)
		}
	}
}

func TestFollowerRedirectsWrites(t *testing.T) {
	n := leaderNode(t)
	n.mu.Lock()
	n.role = RoleFollower
	n.leaderURL = "http://leader:8000"
	n.mu.Unlock()

	req := httptest.NewRequest(http.MethodGet, "/put?key=a&value=1", nil)
	rec := httptest.NewRecorder()
	n.handlePut(rec, req)
	if rec.Code != http.StatusTemporaryRedirect {
		t.Fatalf("status = %d, want 307", rec.Code)
	}
	loc := rec.Header().Get("Location")
	if loc != "http://leader:8000/put?key=a&value=1" {
		t.Fatalf("Location = %q", loc)
	}
}

func TestSyncFromPeerAppliesTombstone(t *testing.T) {
	n := leaderNode(t)
	n.store.Put("a", "old")

	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]store.Value{
			"a": {Timestamp: 1 << 62, Deleted: true},
		})
	}))
	defer peer.Close()

	if !n.syncFromPeer(peer.URL) {
		t.Fatal("syncFromPeer failed")
	}
	if _, ok := n.store.Get("a"); ok {
		t.Fatal("sync did not apply remote tombstone")
	}
}
