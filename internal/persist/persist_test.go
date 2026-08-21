package persist

import (
	"os"
	"path/filepath"
	"testing"

	"nimbusKV/internal/store"
)

func TestSaveAndLoadRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.json")
	kv := store.New()
	kv.Put("a", "1")
	kv.Delete("b")
	Save(path, kv)

	loaded := store.New()
	Load(path, loaded)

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
	kv := store.New()
	Load(filepath.Join(t.TempDir(), "missing.json"), kv)
	if kv.Count() != 0 {
		t.Fatalf("Count() = %d, want 0", kv.Count())
	}
}

func TestLoadLegacyFile(t *testing.T) {
	dir := t.TempDir()
	legacy := filepath.Join(dir, LegacyDataFile)
	if err := os.WriteFile(legacy, []byte(`{"x":{"Data":"99","Timestamp":1}}`), 0644); err != nil {
		t.Fatal(err)
	}

	kv := store.New()
	Load(filepath.Join(dir, "kvstore_data_8000.json"), kv)

	got, ok := kv.Get("x")
	if !ok || got != "99" {
		t.Fatalf("Get(x) = %q, %v; want 99, true", got, ok)
	}
}
