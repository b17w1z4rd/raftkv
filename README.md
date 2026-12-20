# raftkv

A linearizable, fault-tolerant key-value store built on a from-scratch implementation of the **Raft consensus algorithm** in Go. No consensus libraries were used.

```
          PUT /kv/x                     AppendEntries
 client ───────────► leader ─────────────────────────► follower
                       │  ◄─────────── ack (match idx) ─┘
                       │  majority acked → commitIndex++
                       ▼
                  apply channel ──► kv state machine ──► response
```

## Features

| Area | What's implemented |
|---|---|
| Leader election (§5.2) | Randomised election timeouts, term-based voting, log up-to-date check |
| Log replication (§5.3) | Pipelined AppendEntries, conflict truncation, **fast log backtracking** via `ConflictIndex` |
| Safety (§5.4) | Commit only entries from the current term; leaders append a **no-op** on election to commit earlier entries |
| Persistence | `currentTerm`, `votedFor`, and the log are fsynced + atomically renamed before replying to RPCs |
| KV state machine | `get` / `put` / `delete` / `cas`; reads go through the log for **linearizability** |
| Exactly-once | Per-client sequence numbers deduplicate retried writes |
| Transports | In-memory network with partitions and packet loss (tests); JSON-over-HTTP (deployment) |

## Layout

```
raft/        consensus core: node, RPC handlers, storage, transports
kv/          replicated state machine + client request plumbing
cmd/raftkv/  server binary (Raft RPC + HTTP KV API on one port)
```

## Running a 3-node cluster

```bash
go build -o raftkv ./cmd/raftkv
./raftkv -id 127.0.0.1:7001 -peers 127.0.0.1:7002,127.0.0.1:7003 -data ./n1 &
./raftkv -id 127.0.0.1:7002 -peers 127.0.0.1:7001,127.0.0.1:7003 -data ./n2 &
./raftkv -id 127.0.0.1:7003 -peers 127.0.0.1:7001,127.0.0.1:7002 -data ./n3 &

curl -L -X PUT --data hello http://127.0.0.1:7002/kv/greeting   # followers redirect to the leader
curl -L http://127.0.0.1:7003/kv/greeting                        # → hello
curl http://127.0.0.1:7001/status
```

Kill the leader and watch a new one take over within ~300 ms; restart it and it catches up from its persisted log.

## Tests

```bash
go test -race ./...
```

The suite drives clusters over a simulated network and checks:

- exactly one leader per term, and terms stay stable when nothing fails
- re-election after the leader is partitioned; the stale leader steps down on rejoin
- 50 commands replicated in identical order on all 5 replicas
- a leader cut off with a minority **cannot** advance its commit index
- divergent, uncommitted entries from a deposed leader are overwritten, never applied
- full-cluster restart recovers the log from storage
- **state machine safety under 20% random message loss** (all replicas agree on a common prefix)
- KV semantics, compare-and-swap, idempotent retries and replica convergence

## Design notes

- **One mutex per node.** RPCs are always issued with the lock released, and every reply handler re-checks `state` and `currentTerm` before acting, which avoids the classic "reply from an old term" bugs.
- **Never truncate on stale RPCs.** A follower only cuts its log at the first *conflicting* entry, so a delayed duplicate AppendEntries cannot erase entries it has already acknowledged.
- **The apply loop is decoupled** from consensus by a condition variable, so a slow state machine never stalls heartbeats.

## Not (yet) implemented

Log compaction / snapshots (§7), cluster membership changes (§6), and lease-based reads. These are the natural next steps.

## Reference

Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus Algorithm*, USENIX ATC 2014.

## License

MIT
