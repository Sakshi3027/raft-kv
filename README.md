# raft-kv

[![ci](https://github.com/Sakshi3027/raft-kv/actions/workflows/ci.yml/badge.svg)](https://github.com/Sakshi3027/raft-kv/actions/workflows/ci.yml)

**A distributed key-value store in Go that stays correct when machines fail.** raft-kv runs a cluster of 3 or 5 nodes that elect a leader, replicate every write to a majority before acknowledging it, and keep serving linearizable reads and writes through crashes, restarts and network partitions. Raft is implemented from scratch, with no consensus library.

It starts from a question the Raft paper answers on a whiteboard but rarely in code: *what actually happens to a write if the leader dies halfway through it?*

![Architecture: the cluster, and what runs inside one node](docs/images/architecture.png)

| | |
|---|---|
| ![Three nodes start and elect a leader](docs/images/cluster-startup.png) | ![The leader is killed during a write loop](docs/images/failover.png) |
| Three nodes start, elect a leader, and the CLI finds it on its own. | The leader is killed mid write loop. A new one takes over and the writes keep going. |
| ![Chaos test suite passing](docs/images/chaos-tests.png) | ![Term graph before and after pre-vote](docs/images/prevote-before-after.png) |
| Crashes, partitions and a nemesis, checked for linearizability. | A bug the Prometheus graphs caught, and the same test after the fix. |

## What it guarantees

| Situation | What happens |
|---|---|
| The leader crashes in the middle of writes | The survivors elect a new leader in a fraction of a second. Every write that got an OK is still there. |
| The leader gets cut off from the cluster | It can no longer commit or serve reads. The majority moves on, and the old leader steps down when the network heals. |
| The cluster splits in two | Only the side with a majority makes progress. The other side catches up after the split heals. |
| A node restarts | It reloads its term, vote, log and latest snapshot from disk and rejoins without disrupting the leader. |
| A node falls far behind | The leader sends it a snapshot instead of log entries that were already compacted. |
| A client retries a write that already went through | The write is applied once. |

Every read and write is linearizable: all clients see one history, as if there were a single copy of the data.

## Results

**Correctness** (all from the fault injection suite in [`test/fault`](test/fault), run under the race detector in CI on every push)

| Test | Result |
|---|---|
| Leader killed twice during nonstop writes from 4 clients | 0 lost out of roughly 1,300 acknowledged writes |
| Leader isolated from the cluster | No commits or reads on the isolated side, its uncommitted write discarded after heal |
| 5-node cluster split 2 vs 3 | Minority makes no progress, catches up after heal |
| 10% message loss plus random latency | Slower, still correct |
| Chaos: random kills, restarts, partitions and leader isolation | Every history of roughly 4,000 to 5,000 operations checked linearizable by porcupine |
| Checker sanity: reads deliberately broken to skip ReadIndex | Flagged as not linearizable |
| Two leaders in the same term | Never observed, a monitor checks this throughout every fault test |

**Performance** (full method and caveats in [docs/design.md](docs/design.md))

![Throughput and p99 write latency, 3 vs 5 nodes](docs/images/benchmarks.png)

| Nodes | Clients | Ops/sec | p50 write | p99 write | p99 read |
|---|---|---|---|---|---|
| 3 | 4 | 2,586 | 1.6 ms | 4.9 ms | 3.9 ms |
| 3 | 16 | 3,252 | 4.6 ms | 20.3 ms | 11.4 ms |
| 3 | 64 | 3,945 | 14.2 ms | 62.6 ms | 52.8 ms |
| 5 | 4 | 1,865 | 2.2 ms | 5.4 ms | 4.7 ms |
| 5 | 16 | 2,266 | 6.3 ms | 23.9 ms | 17.6 ms |
| 5 | 64 | 2,045 | 25.9 ms | 78.3 ms | 80.0 ms |

- 5 nodes is slower at every load because each write waits for 3 acknowledgements instead of 2. That is the cost of surviving two failures instead of one.
- Failover in a live cluster pauses writes for roughly a quarter of a second.
- All nodes ran on one 2-core VM with every write fsynced, so the absolute numbers mostly measure that machine. The comparison is the useful part.

## Architecture

A write, from the client to an OK:

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Leader
    participant F1 as Follower
    participant F2 as Follower
    C->>L: Put(key, value)
    L->>L: append to log, fsync
    par replicate
        L->>F1: AppendEntries
        L->>F2: AppendEntries
    end
    F1->>F1: check log matches, fsync
    F1-->>L: ack
    Note over L: majority has it, commit
    L->>L: apply to the key-value store
    L-->>C: OK
    F2-->>L: ack (late is fine)
```

A follower that receives a request answers NOT_LEADER with the leader's address, and the client retries there. Reads skip the log but still go through the leader, which first confirms with a majority that it is still in charge.

## Key design decisions

- **Nothing is acknowledged until it is on disk on a majority.** Term and vote are saved before answering a vote request, and log entries are saved before a follower acks. A node that crashes and comes back can never vote twice in a term or forget an entry it agreed to.
- **A leader only commits entries from its own term.** Older entries can sit on a majority and still be overwritten (section 5.4.2 of the paper). They commit along with a newer entry instead.
- **Reads use ReadIndex, not the leader's local state.** A leader that was cut off still believes it leads. Before every read it confirms leadership with a majority, and every new leader commits an empty entry first so it knows what is committed.
- **Pre-vote before every election.** A node asks "would you vote for me?" before raising its term, and peers that hear from a healthy leader say no. A node coming back from a partition can't knock out a working leader.
- **The key-value store is rebuilt on every start.** It is restored from the latest snapshot plus the log after it, so a restart can never apply a delete or an overwrite twice.
- **Writes are applied exactly once.** Every write carries a client id and sequence number. The dedup table lives in the state machine and travels inside snapshots.
- **Crash instead of continuing on a failed disk write.** Running on state that might not be durable can break safety. Restarting from what is on disk can't.
- **Raft does not know about keys.** Log entries are opaque bytes, so Raft is tested on its own and the state machine is swappable.

## Tech stack

Go, gRPC, Protocol Buffers, BadgerDB, Prometheus, Docker Compose, porcupine (linearizability checking), GitHub Actions.

## Repository map

| Folder | Contents |
|---|---|
| `internal/raft` | Elections, pre-vote, log replication, commit rule, ReadIndex, snapshots, InstallSnapshot |
| `internal/storage` | Durable term, vote, log and snapshot on BadgerDB with synced writes |
| `internal/kv` | The state machine: applies committed commands, dedups retries, snapshots and restores itself |
| `internal/transport` | gRPC between nodes |
| `internal/server` | Client-facing gRPC API with leader redirect and per-request metrics |
| `internal/metrics` | Prometheus gauges, counters and latency histograms |
| `client/` | Go client that finds the leader, retries and dedups |
| `cmd/server`, `cmd/client` | The node binary and the `raftctl` CLI |
| `test/fault` | Fault injection network, in-process cluster harness, crash, partition and chaos tests |
| `test/integration` | Real gRPC nodes on localhost, including a full cluster restart |
| `bench/` | Load generator, benchmark runner, plotting script and raw results |
| `deploy/` | Docker Compose cluster and Prometheus config |
| `docs/` | [Design notes](docs/design.md) and images |

## Run it locally

Requires Go 1.26+.

```bash
git clone https://github.com/Sakshi3027/raft-kv.git
cd raft-kv
make cluster                    # 3 nodes on localhost, ctrl-c to stop
```

In another terminal:

```bash
./bin/raftctl put user:1 sakshi
./bin/raftctl get user:1
./bin/raftctl -addrs localhost:8003 get user:1    # a follower redirects to the leader
```

Kill whichever node is leading and the next command still works.

**With Docker** (3 nodes plus Prometheus on [localhost:9090](http://localhost:9090)):

```bash
make cluster-up
make cluster-logs
make cluster-down               # also deletes the volumes
```

Each node keeps its data in its own volume, so a stopped container comes back from disk and catches up.

## Observability

Every node serves `/metrics` and `/healthz` (ports 9101 to 9103 locally and in Docker).

| Metric | Meaning |
|---|---|
| `raft_term`, `raft_is_leader` | Current term and whether this node leads |
| `raft_commit_index`, `raft_last_index`, `raft_snapshot_index` | Where the log is |
| `raft_term_changes_total` | Elections, as seen by this node |
| `kv_requests_total{op,status}` | Requests by operation and outcome |
| `kv_request_duration_seconds{op}` | Latency histogram |

![Prometheus during a leader kill and restart under load](docs/images/metrics.png)

## Tests and benchmarks

```bash
make race          # every test with the race detector (42 tests)
make chaos         # the full fault injection suite, about 30 seconds
./bench/run.sh     # 3 and 5 node clusters at 4, 16 and 64 clients
python3 bench/plot.py
```

## Notes from building it

- **Prometheus found a bug the tests missed.** After a killed leader restarted under load, the term jumped from 2 to 18 and leadership changed twice. The restarted node couldn't reach the leader yet, kept starting elections with higher terms, and deposed a healthy leader. Pre-vote and a shorter gRPC reconnect backoff fixed it, and `TestRejoinDoesNotDisrupt` now fails without pre-vote.
- **The first chaos test was too gentle.** Breaking reads on purpose only got caught reliably once the nemesis started isolating the current leader specifically. A checker that never fails proves nothing, so I tested it.
- **The fault tests caught a shutdown race.** The store could close while committed entries were still being applied to it. Ordinary tests shut down calmly and never hit it.
- **The obvious commit rule is wrong.** Committing as soon as a majority has an entry looks right and isn't. Getting this one right meant reading figure 8 of the paper several times.

## Known limitations

- **No membership changes.** Cluster size is fixed at startup. Joint consensus is the next feature.
- **One AppendEntries per proposal.** Entries are not batched per peer, and every entry is fsynced on its own. Batching and group commit are the biggest throughput wins left.
- **Every read costs a heartbeat round.** Leader leases would remove it, at the price of trusting bounded clock drift.
- **Snapshots go in one message.** Very large state would need chunked InstallSnapshot.
- **Benchmarks ran on one 2-core VM.** Treat them as relative, not as production capacity.

More on every decision and trade-off in [docs/design.md](docs/design.md).

## Regenerating protos

```bash
make proto
```

Needs `protoc` (or `pip install grpcio-tools`), `protoc-gen-go` and `protoc-gen-go-grpc`.

## References

- [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf) (the Raft paper, extended version)
- [Consensus: Bridging Theory and Practice](https://github.com/ongardie/dissertation) (Ongaro's thesis, for pre-vote)
- [porcupine](https://github.com/anishathalye/porcupine)

## License

MIT, see [LICENSE](LICENSE).
