package main

import (
	"sync"
	"time"
)

type Value struct {
	Data      string
	Timestamp int64
	Deleted   bool `json:",omitempty"`
}

type KVStore struct {
	store map[string]Value
	mu    sync.RWMutex
}

func NewKVStore() *KVStore {
	return &KVStore{
		store: make(map[string]Value),
	}
}

func (kv *KVStore) Put(key string, value string) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.store[key] = Value{
		Data:      value,
		Timestamp: time.Now().UnixNano(),
		Deleted:   false,
	}
}

func (kv *KVStore) Get(key string) (string, bool) {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	val, ok := kv.store[key]
	if !ok || val.Deleted {
		return "", false
	}
	return val.Data, true
}

func (kv *KVStore) Delete(key string) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.store[key] = Value{
		Timestamp: time.Now().UnixNano(),
		Deleted:   true,
	}
}

func (kv *KVStore) Snapshot() map[string]Value {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	copyMap := make(map[string]Value, len(kv.store))
	for k, v := range kv.store {
		copyMap[k] = v
	}
	return copyMap
}

func (kv *KVStore) Count() int {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	n := 0
	for _, v := range kv.store {
		if !v.Deleted {
			n++
		}
	}
	return n
}

func (kv *KVStore) Load(data map[string]Value) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	for k, incoming := range data {
		current, exists := kv.store[k]
		if !exists || incoming.Timestamp > current.Timestamp {
			kv.store[k] = incoming
		}
	}
}
