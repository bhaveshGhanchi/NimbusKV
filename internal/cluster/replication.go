package cluster

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"nimbusKV/internal/store"
)

func (n *Node) replicateToPeer(peer, key, value string) bool {
	target := fmt.Sprintf(
		"%s/put?key=%s&value=%s&replica=1",
		peer,
		url.QueryEscape(key),
		url.QueryEscape(value),
	)
	return n.requestOK(target)
}

func (n *Node) replicateDeleteToPeer(peer, key string) bool {
	target := fmt.Sprintf(
		"%s/delete?key=%s&replica=1",
		peer,
		url.QueryEscape(key),
	)
	return n.requestOK(target)
}

func (n *Node) requestOK(target string) bool {
	for attempts := 0; attempts < 2; attempts++ {
		resp, err := n.client.Get(target)
		if err != nil {
			log.Printf("Failed request %s: %v", target, err)
			time.Sleep(50 * time.Millisecond)
			continue
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			return true
		}
		return false
	}
	return false
}

func (n *Node) replicateToQuorum(send func(peer string) bool) int {
	n.mu.Lock()
	members := n.memberURLsLocked()
	self := n.URL
	n.mu.Unlock()

	var success int64 = 1
	var wg sync.WaitGroup
	for _, peer := range members {
		if peer == self {
			continue
		}
		wg.Add(1)
		go func(peer string) {
			defer wg.Done()
			if send(peer) {
				atomic.AddInt64(&success, 1)
			}
		}(peer)
	}
	wg.Wait()
	return int(success)
}

func (n *Node) replicatePut(key, value string) int {
	return n.replicateToQuorum(func(peer string) bool {
		return n.replicateToPeer(peer, key, value)
	})
}

func (n *Node) replicateDelete(key string) int {
	return n.replicateToQuorum(func(peer string) bool {
		return n.replicateDeleteToPeer(peer, key)
	})
}

func (n *Node) syncFromPeer(peer string) bool {
	if peer == "" || peer == n.URL {
		return false
	}
	resp, err := n.client.Get(peer + "/dump")
	if err != nil {
		log.Printf("Failed to sync from %s: %v", peer, err)
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false
	}
	var data map[string]store.Value
	if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
		log.Printf("Failed to decode snapshot from %s: %v", peer, err)
		return false
	}
	n.store.Load(data)
	n.persistStore()
	log.Printf("Successfully synced %d keys from %s", len(data), peer)
	return true
}
