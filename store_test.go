package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPutGetDelete(t *testing.T) {
	kv := NewKVStore()
	kv.Put("a", "1")

	got, ok := kv.Get("a")
	if !ok || got != "1" {
		t.Fatalf("Get(a) = %q, %v; want 1, true", got, ok)
	}

	kv.Delete("a")
	if _, ok := kv.Get("a"); ok {
		t.Fatal("Get(a) succeeded after delete")
	}
}

func TestDeleteWritesTombstone(t *testing.T) {
	kv := NewKVStore()
	kv.Put("a", "1")
	kv.Delete("a")

	snap := kv.Snapshot()
	val, ok := snap["a"]
	if !ok {
		t.Fatal("tombstone missing from snapshot")
	}
	if !val.Deleted {
		t.Fatal("snapshot value was not marked deleted")
	}
}

func TestLoadLastWriteWins(t *testing.T) {
	kv := NewKVStore()
	kv.Load(map[string]Value{
		"a": {Data: "old", Timestamp: 1},
	})
	kv.Load(map[string]Value{
		"a": {Data: "new", Timestamp: 2},
	})

	got, ok := kv.Get("a")
	if !ok || got != "new" {
		t.Fatalf("Get(a) = %q, %v; want new, true", got, ok)
	}

	kv.Load(map[string]Value{
		"a": {Data: "stale", Timestamp: 1},
	})
	got, ok = kv.Get("a")
	if !ok || got != "new" {
		t.Fatalf("stale load overwrote value: %q, %v", got, ok)
	}
}

func TestLoadAppliesNewerTombstone(t *testing.T) {
	kv := NewKVStore()
	kv.Load(map[string]Value{
		"a": {Data: "1", Timestamp: 1},
	})
	kv.Load(map[string]Value{
		"a": {Timestamp: 2, Deleted: true},
	})

	if _, ok := kv.Get("a"); ok {
		t.Fatal("key should be deleted after newer tombstone")
	}
	if kv.Count() != 0 {
		t.Fatalf("Count() = %d, want 0", kv.Count())
	}
}

func TestPutAfterDelete(t *testing.T) {
	kv := NewKVStore()
	kv.Put("a", "1")
	kv.Delete("a")
	time.Sleep(time.Millisecond)
	kv.Put("a", "2")

	got, ok := kv.Get("a")
	if !ok || got != "2" {
		t.Fatalf("Get(a) = %q, %v; want 2, true", got, ok)
	}
}

func TestPersistAndLoadRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.json")
	kv := NewKVStore()
	kv.Put("a", "1")
	kv.Delete("b")
	persistSnapshot(path, kv)

	loaded := NewKVStore()
	loadSnapshot(path, loaded)

	got, ok := loaded.Get("a")
	if !ok || got != "1" {
		t.Fatalf("Get(a) = %q, %v; want 1, true", got, ok)
	}
	snap := loaded.Snapshot()
	if !snap["b"].Deleted {
		t.Fatal("tombstone for b was not persisted")
	}
}

func TestLoadMissingFile(t *testing.T) {
	kv := NewKVStore()
	loadSnapshot(filepath.Join(t.TempDir(), "missing.json"), kv)
	if kv.Count() != 0 {
		t.Fatalf("Count() = %d, want 0", kv.Count())
	}
}

func TestLoadLegacyFile(t *testing.T) {
	dir := t.TempDir()
	legacy := filepath.Join(dir, legacyDataFile)
	if err := os.WriteFile(legacy, []byte(`{"x":{"Data":"99","Timestamp":1}}`), 0644); err != nil {
		t.Fatal(err)
	}

	kv := NewKVStore()
	loadSnapshot(filepath.Join(dir, "kvstore_data_8000.json"), kv)

	got, ok := kv.Get("x")
	if !ok || got != "99" {
		t.Fatalf("Get(x) = %q, %v; want 99, true", got, ok)
	}
}

func TestParsePeersAndQuorum(t *testing.T) {
	if got := parsePeers(" http://localhost:8000, http://localhost:8001 , "); len(got) != 2 {
		t.Fatalf("parsePeers got %#v", got)
	}
	if quorumSize(0) != 1 {
		t.Fatalf("empty peers quorum = %d, want 1", quorumSize(0))
	}
	if quorumSize(3) != 2 {
		t.Fatalf("3 peers quorum = %d, want 2", quorumSize(3))
	}
}
