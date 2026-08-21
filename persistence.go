package main

import (
	"encoding/json"
	"log"
	"os"
	"path/filepath"
)

const legacyDataFile = "kvstore_data.json"

func persistSnapshot(path string, kv *KVStore) {
	if path == "" {
		return
	}
	snapshot := kv.Snapshot()
	data, err := json.MarshalIndent(snapshot, "", " ")
	if err != nil {
		log.Printf("Failed to marshal snapshot: %v", err)
		return
	}
	tmpFile := path + ".tmp"
	if err = os.WriteFile(tmpFile, data, 0644); err != nil {
		log.Printf("Failed to write data file: %v", err)
		return
	}
	if err = os.Rename(tmpFile, path); err != nil {
		log.Printf("Failed to rename data file: %v", err)
		return
	}
}

func loadSnapshot(path string, kv *KVStore) {
	if path == "" {
		return
	}
	data, err := os.ReadFile(path)
	if err != nil && os.IsNotExist(err) {
		legacy := filepath.Join(filepath.Dir(path), legacyDataFile)
		if legacy != path {
			data, err = os.ReadFile(legacy)
		}
	}
	if err != nil {
		if os.IsNotExist(err) {
			log.Printf("No existing data file found, starting with empty store")
			return
		}
		log.Printf("Failed to read data file: %v", err)
		return
	}

	var snapshot map[string]Value
	if err := json.Unmarshal(data, &snapshot); err != nil {
		log.Printf("Failed to unmarshal data file: %v", err)
		return
	}

	kv.Load(snapshot)
	log.Printf("Loaded %d keys from data file", len(snapshot))
}

func (n *Node) persistStore() {
	n.persistMu.Lock()
	defer n.persistMu.Unlock()
	persistSnapshot(n.dataFile, n.store)
}

func (n *Node) loadStore() {
	loadSnapshot(n.dataFile, n.store)
}
