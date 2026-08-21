# NimbusKV

A small replicated key-value store in Go. Each node keeps data in memory, snapshots it to disk, and participates in a Raft-style cluster: one leader, majority votes, and dynamic membership.

It is a learning / portfolio system, not a replacement for etcd or Redis. The interesting parts are leader election, membership, quorum writes, and crash-safe persistence — all in the Go standard library with no third-party dependencies.

## Highlights

- **3-node cluster** with majority quorum (`n/2 + 1`). One node can die and the remaining **2 of 3** still elect a leader and accept writes.
- **12 HTTP endpoints**: client KV, cluster control, health/metrics, and internal vote/heartbeat RPCs.
- **Leader-only writes** with `307` redirect from followers; optional linearizable reads via `?consistent=1`.
- **Tombstone deletes** plus last-write-wins timestamps so a stale replica cannot resurrect a key.
- **Atomic JSON snapshots** (`*.tmp` then rename) and per-node data files so local processes do not clobber each other.
- **25 automated tests** covering the store, HTTP handlers, replication, join, election, and leader failover.

## Architecture

```
Client
  │  PUT/DELETE  (followers 307 → leader)
  ▼
Leader  ──heartbeat / vote / replicate──►  Follower
  │                                         Follower
  ▼
quorum (n/2+1) then local commit + disk snapshot
```

Each process is a `Node`:

| Piece | File | Role |
|---|---|---|
| In-memory map + RWMutex | `store.go` | Put/Get/Delete, tombstones, LWW merge |
| Disk snapshot | `persistence.go` | Atomic write, legacy-file load |
| Raft-style election | `election.go` | Terms, RequestVote, heartbeats |
| Membership | `membership.go` | Join/leave, gossip member list on heartbeat |
| Replication | `replication.go` | Parallel majority put/delete, dump sync |
| HTTP API | `handler.go` | Client + cluster + internal RPCs |
| Process wiring | `node.go`, `main.go` | Timeouts, advertise URL, graceful shutdown |

### Consistency model

| Operation | Behavior |
|---|---|
| Write (`/put`, `/delete`) | Must hit the **leader**. Leader replicates to peers in parallel, then commits locally only if acknowledgements ≥ quorum. |
| Read (`/get`) | Local, may be briefly stale. `?consistent=1` redirects to the leader. |
| Delete | Writes a **tombstone** (not a map delete) so startup sync cannot revive the key. |
| Conflict | Nanosecond timestamp; higher timestamp wins on merge (`Load`). |
| Leader crash | Followers time out (800–1500ms), start an election, majority of the **configured voter set** wins. Failed nodes stay in that set until `/leave`, so a 1-node minority cannot elect itself. |

This is not full Raft log replication. There is no replicated log or joint consensus for membership. Heartbeats carry the member list; values replicate as whole-key puts/deletes.

## Run locally

Requires Go 1.26+.

Single node (becomes leader immediately, quorum 1):

```bash
go run .
curl 'http://localhost:8000/put?key=a&value=1'
curl 'http://localhost:8000/get?key=a'
curl 'http://localhost:8000/cluster'
```

Three-node cluster (three terminals):

```bash
PEERS=http://localhost:8000,http://localhost:8001,http://localhost:8002

go run . -port 8000 -advertise http://localhost:8000 -peers $PEERS
go run . -port 8001 -advertise http://localhost:8001 -peers $PEERS
go run . -port 8002 -advertise http://localhost:8002 -peers $PEERS
```

Then:

```bash
curl http://localhost:8000/cluster
curl -L 'http://localhost:8000/put?key=a&value=1'   # -L follows 307 to the leader
curl 'http://localhost:8001/get?key=a'
```

Each node writes `kvstore_data_<port>.json` in the working directory.

Add a fourth node to a live cluster:

```bash
go run . -port 8003 -advertise http://localhost:8003 \
  -peers http://localhost:8000,http://localhost:8001,http://localhost:8002
```

Or join explicitly:

```bash
curl 'http://localhost:8000/join?url=http://localhost:8003'
```

Remove a voter (do this after a node is gone for good, or a 1-of-3 failure will still keep quorum at 2, which is what you want):

```bash
curl 'http://localhost:8000/leave?url=http://localhost:8002'
```

## HTTP API

Client writes must reach the leader. Followers return **307 Temporary Redirect** to the leader URL. Use `curl -L`.

If no leader is elected yet, writes return **503**.

| Method / path | Example | What it does |
|---|---|---|
| `/put` | `curl -L 'http://localhost:8000/put?key=a&value=1'` | Majority write |
| `/get` | `curl 'http://localhost:8000/get?key=a'` | Local read |
| `/get?consistent=1` | `curl -L 'http://localhost:8000/get?key=a&consistent=1'` | Read on leader |
| `/delete` | `curl -L 'http://localhost:8000/delete?key=a'` | Majority tombstone |
| `/dump` | `curl 'http://localhost:8000/dump'` | Full snapshot, including tombstones (used for catch-up) |
| `/cluster` | `curl 'http://localhost:8000/cluster'` | `{self, role, term, leader, members}` |
| `/leader` | `curl 'http://localhost:8000/leader'` | Current leader URL, role, term |
| `/join` | `curl 'http://localhost:8000/join?url=http://host:8003'` | Add a voter (redirects to leader) |
| `/leave` | `curl 'http://localhost:8000/leave?url=http://host:8003'` | Remove a voter |
| `/health` | `curl 'http://localhost:8000/health'` | `OK` — liveness only |
| `/metrics` | `curl 'http://localhost:8000/metrics'` | Role, term, member count, request counters, live keys |

Internal (do not call by hand unless debugging):

| Path | Body | Purpose |
|---|---|---|
| `POST /vote` | `{"term":1,"candidateId":"http://..."}` | RequestVote |
| `POST /heartbeat` | `{"term":1,"leaderId":"http://...","members":[...]}` | Leader heartbeat + membership gossip |
| `/put?...&replica=1` | — | Follower apply; skips a second quorum |

## Flags and environment

Flags win over environment variables.

| Flag | Env | Default | Purpose |
|---|---|---|---|
| `-host` | | `0.0.0.0` | Bind address |
| `-port` | `PORT` (documentational; pass `-port`) | `8000` | Bind port |
| `-advertise` | `NIMBUS_ADVERTISE` | `http://localhost:<port>` | URL **other nodes** use to reach this one |
| `-peers` | `NIMBUS_PEERS` | empty | Comma-separated initial voter URLs |
| `-data` | `NIMBUS_DATA` | `kvstore_data_<port>.json`, or `/data/kvstore.json` if `/data` exists | Snapshot path |
| `-heartbeat` | | `200ms` | Leader heartbeat interval |
| `-election-min` | | `800ms` | Minimum election timeout |
| `-election-max` | | `1500ms` | Maximum election timeout |

Heartbeats must stay shorter than the election timeout. If peers are far apart, raise both (for example `-heartbeat 500ms -election-min 2s -election-max 4s`).

## Tests

```bash
go test ./...
```

25 tests:

- Store: tombstones, last-write-wins, persist/load, legacy filename migration
- Handlers: validation, majority failure, replica path, 307 redirect, metrics
- Cluster: single leader, replicate to all 3 nodes, failover elects a new leader, `/join` adds a member

## Project layout

```text
store.go           KV map, timestamps, tombstones
persistence.go     Atomic JSON snapshot
election.go        Terms, votes, heartbeats
membership.go      Join / leave / cluster view
replication.go     Parallel quorum replicate + dump sync
handler.go         HTTP API
node.go            Node lifecycle and timers
main.go            Flags, env, HTTP server, SIGINT
store_test.go      Unit tests for the map and disk
handler_test.go    HTTP and redirect tests
cluster_test.go    1- and 3-node election / failover
```

## Limitations (intentional)

- Not a Raft log: a leader that commits a write, then dies before followers apply, can lose that write after failover (mitigated by waiting for majority before ACK, but there is no log replay).
- Membership changes are gossiped on heartbeats, not jointly committed.
- Clocks are local nanoseconds; two concurrent writes can invert under severe skew.
- Tombstones are never compacted.
- No TLS, auth, or max-value size limits.
- JSON-on-disk will not scale to large datasets.
