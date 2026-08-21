package store

import (
	"testing"
	"time"
)

func TestPutGetDelete(t *testing.T) {
	kv := New()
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
	kv := New()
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
	kv := New()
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
	kv := New()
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
	kv := New()
	kv.Put("a", "1")
	kv.Delete("a")
	time.Sleep(time.Millisecond)
	kv.Put("a", "2")

	got, ok := kv.Get("a")
	if !ok || got != "2" {
		t.Fatalf("Get(a) = %q, %v; want 2, true", got, ok)
	}
}
