package cluster

import (
	"math/rand"
	"net/http"
	"sync"
	"time"

	"nimbusKV/internal/persist"
	"nimbusKV/internal/store"
)

type Role string

const (
	RoleFollower  Role = "follower"
	RoleCandidate Role = "candidate"
	RoleLeader    Role = "leader"
)

type Config struct {
	URL                string
	DataFile           string
	Seeds              []string
	HeartbeatInterval  time.Duration
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	ClientTimeout      time.Duration
	FailureAfter       time.Duration
}

type Member struct {
	URL      string `json:"url"`
	Alive    bool   `json:"alive"`
	LastSeen int64  `json:"lastSeen"`
}

type Node struct {
	cfg      Config
	URL      string
	dataFile string
	store    *store.KVStore
	client   *http.Client

	mu              sync.Mutex
	persistMu       sync.Mutex
	role            Role
	currentTerm     int64
	votedFor        string
	leaderURL       string
	members         map[string]*Member
	seeds           []string
	electionTimeout time.Duration
	lastHeartbeat   time.Time

	stop    chan struct{}
	stopDo  sync.Once
	resetCh chan struct{}

	totalRequests int64
	totalWrites   int64
	totalReads    int64
	totalDeletes  int64
}

func applyDefaults(cfg *Config) {
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = 200 * time.Millisecond
	}
	if cfg.ElectionTimeoutMin == 0 {
		cfg.ElectionTimeoutMin = 800 * time.Millisecond
	}
	if cfg.ElectionTimeoutMax == 0 {
		cfg.ElectionTimeoutMax = 1500 * time.Millisecond
	}
	if cfg.ClientTimeout == 0 {
		cfg.ClientTimeout = 400 * time.Millisecond
	}
	if cfg.FailureAfter == 0 {
		cfg.FailureAfter = 2 * time.Second
	}
	if cfg.ElectionTimeoutMax < cfg.ElectionTimeoutMin {
		cfg.ElectionTimeoutMax = cfg.ElectionTimeoutMin
	}
}

func NewNode(cfg Config) *Node {
	applyDefaults(&cfg)
	n := &Node{
		cfg:      cfg,
		URL:      cfg.URL,
		dataFile: cfg.DataFile,
		store:    store.New(),
		client:   &http.Client{Timeout: cfg.ClientTimeout},
		role:     RoleFollower,
		members:  make(map[string]*Member),
		seeds:    append([]string(nil), cfg.Seeds...),
		stop:     make(chan struct{}),
		resetCh:  make(chan struct{}, 1),
	}
	n.loadStore()
	return n
}

func (n *Node) persistStore() {
	n.persistMu.Lock()
	defer n.persistMu.Unlock()
	persist.Save(n.dataFile, n.store)
}

func (n *Node) loadStore() {
	persist.Load(n.dataFile, n.store)
}

func (n *Node) Start() {
	n.mu.Lock()
	if n.URL != "" {
		n.addMemberLocked(n.URL)
	}
	for _, seed := range n.seeds {
		n.addMemberLocked(seed)
	}
	n.resetElectionTimeoutLocked()
	n.mu.Unlock()

	for _, seed := range n.seeds {
		if seed != n.URL {
			n.joinVia(seed)
		}
	}
	go n.run()
}

func (n *Node) Stop() {
	n.stopDo.Do(func() {
		close(n.stop)
	})
}

func (n *Node) Role() Role {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role
}

func (n *Node) Leader() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderURL
}

func (n *Node) Term() int64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm
}

func (n *Node) MemberURLs() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.memberURLsLocked()
}

func (n *Node) run() {
	for {
		select {
		case <-n.stop:
			return
		default:
		}

		n.mu.Lock()
		role := n.role
		hb := n.cfg.HeartbeatInterval
		electionWait := n.electionTimeout
		n.mu.Unlock()

		if role == RoleLeader {
			n.broadcastHeartbeat()
			select {
			case <-n.stop:
				return
			case <-time.After(hb):
			}
			continue
		}

		select {
		case <-n.stop:
			return
		case <-n.resetCh:
			continue
		case <-time.After(electionWait):
			n.mu.Lock()
			stillFollower := n.role != RoleLeader
			due := time.Since(n.lastHeartbeat) >= n.electionTimeout
			n.mu.Unlock()
			if stillFollower && due {
				n.startElection()
			}
		}
	}
}

func (n *Node) resetElectionTimeoutLocked() {
	span := n.cfg.ElectionTimeoutMax - n.cfg.ElectionTimeoutMin
	n.electionTimeout = n.cfg.ElectionTimeoutMin
	if span > 0 {
		n.electionTimeout += time.Duration(rand.Int63n(int64(span) + 1))
	}
	n.lastHeartbeat = time.Now()
}

func (n *Node) becomeFollowerLocked(term int64, leader string) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
	}
	n.role = RoleFollower
	if leader != "" {
		n.leaderURL = leader
	}
	n.resetElectionTimeoutLocked()
}
