# raft-kv

[![ci](https://github.com/Sakshi3027/raft-kv/actions/workflows/ci.yml/badge.svg)](https://github.com/Sakshi3027/raft-kv/actions/workflows/ci.yml)

**A distributed key-value store in Go that stays correct when machines fail.** raft-kv runs a cluster of 3 or 5 nodes that elect a leader, replicate every write to a majority before acknowledging it, and keep serving linearizable reads and writes through crashes, restarts and network partitions. Raft is implemented from scratch, with no consensus library.

It starts from a question the Raft paper answers on a whiteboard but rarely in code: *what actually happens to a write if the leader dies halfway through it?* From there it grew into the rest of what a production store needs: batching and group commit, live membership changes, leader leases and follower reads, Multi-Raft sharding, and testing at four levels, from fuzzing single RPCs up to real containers with real network cuts.

![Killing the leader of a live cluster under load, recorded from its metrics](docs/images/failover.gif)

![Architecture: the cluster, and what runs inside one node](docs/images/architecture.png)

| | |
|---|---|
| ![Three nodes start and elect a leader](docs/images/cluster-startup.png) | ![Jepsen-style run against Docker containers](docs/images/jepsen.png) |
| Three nodes start, elect a leader, and the CLI finds it on its own. | Five containers, iptables partitions, kill -9 and frozen leaders, every history checked. |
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
| A node is added or removed while the cluster is serving traffic | The change commits like any other write. Quorum follows the new config, and a removed node can't disrupt the cluster afterwards. |

Every read and write is linearizable: all clients see one history, as if there were a single copy of the data. With sharding on, that holds per key: each key lives in exactly one raft group, and there are no transactions across keys.

## Results

**Correctness** (from the fault injection suite in [`test/fault`](test/fault), the simulator in [`test/sim`](test/sim) and the Docker runs in [`test/jepsen`](test/jepsen), all in CI on every push)

| Test | Result |
|---|---|
| Leader killed twice during nonstop writes from 4 clients | 0 lost out of roughly 1,300 acknowledged writes |
| Leader isolated from the cluster | No commits or reads on the isolated side, its uncommitted write discarded after heal |
| 5-node cluster split 2 vs 3 | Minority makes no progress, catches up after heal |
| 10% message loss plus random latency | Slower, still correct |
| Chaos: random kills, restarts, partitions and leader isolation | Every history of roughly 4,000 to 5,000 operations checked linearizable by porcupine |
| Checker sanity: reads deliberately broken to skip ReadIndex | Flagged as not linearizable |
| Two leaders in the same term | Never observed, a monitor checks this throughout every fault test |
| Seeded simulation: hundreds of in-memory clusters, each with its own seed for faults, latencies, duplicated messages, workload and election timeouts | Every seed linearizable, no node ever applies a different entry at the same index |
| Simulator sanity: the same broken reads | Caught by about half of the seeds |
| Membership changes in the simulator: the nemesis adds and removes nodes mid-chaos | Still linearizable, 69 changes across 40 seeds in one run |
| Replace a node over gRPC: add n4, remove and kill an original | Every key still readable, n4 serves reads on its own |
| Lease reads and follower reads in the simulator, picked per seed | Still linearizable across 40 seeds with every combination of the two |
| Simulator sanity: leases made 20x too long | Flagged as not linearizable |
| Jepsen-style run: 5 Docker containers, iptables partitions, leader isolation, kill -9, frozen leaders, slow links | Every history linearizable, about 93,000 ops in a minute with ReadIndex and 33,000 with leases + follower reads |
| Same run with leases made 20x too long | Caught: a leader frozen with `docker pause` wakes up and serves a stale read |
| Fuzzing AppendEntries sequences, snapshot decoding, apply and restore | Found two log-corruption holes and a poison-pill key, all fixed. About 300,000 AppendEntries sequences a minute, clean since |

**Performance** (full method and caveats in [docs/design.md](docs/design.md))

![Throughput and p99 write latency, 3 vs 5 nodes](docs/images/benchmarks.png)

| Nodes | Clients | Ops/sec | vs. before batching | p50 write | p99 write | p99 read |
|---|---|---|---|---|---|---|
| 3 | 4 | 2,662 | +2% | 1.5 ms | 4.2 ms | 3.2 ms |
| 3 | 16 | 4,200 | +37% | 3.1 ms | 49.8 ms | 10.5 ms |
| 3 | 64 | 4,072 | +42% | 10.0 ms | 191.9 ms | 179.9 ms |
| 5 | 4 | 1,730 | +5% | 2.2 ms | 6.3 ms | 5.5 ms |
| 5 | 16 | 2,615 | +28% | 5.3 ms | 35.2 ms | 15.9 ms |
| 5 | 64 | 2,922 | +39% | 14.0 ms | 194.5 ms | 169.3 ms |

- **Batching and group commit raised throughput by up to 42%** under concurrent load (chart below). At low concurrency there is little to batch, so the gain is small.
- 5 nodes is slower at every load because each write waits for 3 acknowledgements instead of 2. That is the cost of surviving two failures instead of one.
- Failover in a live cluster pauses writes for roughly a quarter of a second.
- All nodes ran on one 2-core VM with every write fsynced, so the absolute numbers mostly measure that machine, and tail latency at 64 clients is mostly CPU contention. The comparisons are the useful part. Each number is the median of 3 runs.

![Throughput before and after batching and group commit](docs/images/batching-before-after.png)

**Multi-Raft** (`./bench/scaleout.sh`, every node a container with the same small CPU budget)

![Throughput and write latency with and without multi-raft placement](docs/images/multi-raft.png)

- **More groups on the same nodes doesn't help.** Every node still stores and applies every write, so 4 groups on 3 nodes runs about as fast as 1 (also true on the shared VM, `./bench/shards.sh`).
- **Spreading groups over more nodes does.** 6 nodes with each group on 3 of them gives 24% more throughput and cuts p50 write latency from 73 ms to 28 ms, because each node handles half the writes. It's short of 2x because the load generator runs on the same 2 cores as the containers.

**Reads** (3 nodes, 90% reads, `./bench/reads.sh`)

![Throughput and read latency for each read mode](docs/images/read-modes.png)

| Read mode | Ops/sec, 16 clients | Ops/sec, 64 clients | p50 read, 64 clients |
|---|---|---|---|
| ReadIndex (default) | 5,381 | 6,551 | 8.9 ms |
| Leader lease | 9,393 | 12,577 | 4.0 ms |
| Follower reads | 4,130 | 5,183 | 11.3 ms |
| Follower reads + lease | 5,898 | 9,280 | 5.8 ms |

- **Leases nearly double read throughput.** The leader stops paying a heartbeat round per read and answers from its lease while a majority has recently acked it.
- **Follower reads lose on this box**, because all three nodes share the same two cores, so spreading reads adds a network hop without adding capacity. On separate machines they take read load off the leader, and with leases on the leader answers their read index requests without a heartbeat round.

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

A follower that receives a request answers NOT_LEADER with the leader's address, and the client retries there. Reads skip the log but still go through the leader, which first confirms with a majority that it is still in charge (or, with leases on, trusts a recent majority ack).

With sharding, one process runs several of these raft groups side by side:

```mermaid
flowchart LR
    C[Client] -->|"key -> group by hash"| API
    subgraph node [one raft-kv process]
        API[KV API] --> G0[group 0: log, store, state machine]
        API --> G1[group 1]
        API --> G2[group 2]
        G0 & G1 & G2 --> T[shared gRPC transport]
    end
    T <-->|"AppendEntries{group: 1}"| P[peers]
```

Each group elects its own leader, so leadership spreads across the nodes. With `-replicas`, each group only lives on some of them.

## Key design decisions

- **Nothing is acknowledged until it is on disk on a majority.** Term and vote are saved before answering a vote request, and log entries are saved before a follower acks. A node that crashes and comes back can never vote twice in a term or forget an entry it agreed to.
- **A leader only commits entries from its own term.** Older entries can sit on a majority and still be overwritten (section 5.4.2 of the paper). They commit along with a newer entry instead.
- **Reads use ReadIndex, not the leader's local state.** A leader that was cut off still believes it leads. Before every read it confirms leadership with a majority, and every new leader commits an empty entry first so it knows what is committed.
- **Leader leases are opt-in.** With `-lease-reads`, a leader that a majority acked within the last 90% of the minimum election timeout answers reads without a heartbeat round. It's safe because followers refuse to vote while they still hear from a leader, and a restarted node holds its vote for one election timeout. It does assume clocks tick at about the same rate, which is why it's off by default.
- **Followers can serve reads too.** A follower asks the leader for a read index, waits until it has applied that far, and answers from its own copy. Still linearizable, and the client opts in per request.
- **Multi-Raft for scale.** With `-shards N` a server runs N independent raft groups, each with its own log, storage, state machine and leader. A key belongs to one group by FNV hash. Raft RPCs carry a group id and share one set of connections. With `-replicas R` each group lives on R of the nodes, placed round robin from the peer list so every node computes the same layout without a coordinator. A node asked about a group it doesn't host points the client at one that does.
- **Pre-vote before every election.** A node asks "would you vote for me?" before raising its term, and peers that hear from a healthy leader say no. A node coming back from a partition can't knock out a working leader.
- **The key-value store is rebuilt on every start.** It is restored from the latest snapshot plus the log after it, so a restart can never apply a delete or an overwrite twice.
- **Writes are applied exactly once.** Every write carries a client id and sequence number. The dedup table lives in the state machine and travels inside snapshots.
- **Batching and group commit on the write path.** One replicator per follower sends everything that piled up in a single AppendEntries. The leader writes its log to disk in parallel with replication, one fsync covers a whole batch, and it only counts itself toward a majority once its own copy is on disk.
- **Crash instead of continuing on a failed disk write.** Running on state that might not be durable can break safety. Restarting from what is on disk can't.
- **Membership changes one node at a time.** Single-server changes (Raft thesis section 4.1): any majority of the old config overlaps any majority of the new one, so two leaders can never win at once. A config entry takes effect as soon as it is in a node's log, a leader commits an entry in its own term before changing the config, and only one change can be in flight.
- **Raft does not know about keys.** Log entries are opaque bytes, so Raft is tested on its own and the state machine is swappable.

## Tech stack

Go, gRPC, Protocol Buffers, BadgerDB, Prometheus, Docker Compose, porcupine (linearizability checking), GitHub Actions.

## Repository map

| Folder | Contents |
|---|---|
| `internal/raft` | Elections, pre-vote, replication with batching and group commit, commit rule, ReadIndex, leader leases, follower reads, snapshots, membership changes, one raft group per node instance |
| `internal/storage` | Durable term, vote, log and snapshot on BadgerDB with synced writes |
| `internal/kv` | The state machine: applies committed commands, dedups retries, snapshots and restores itself |
| `internal/transport` | gRPC between nodes |
| `internal/server` | Client-facing gRPC API with leader redirect and per-request metrics |
| `internal/metrics` | Prometheus gauges, counters and latency histograms |
| `client/` | Go client that finds the leader, retries and dedups |
| `cmd/server`, `cmd/client` | The node binary and the `raftctl` CLI |
| `test/fault` | Fault injection network, in-process cluster harness, crash, partition and chaos tests |
| `test/sim` | Seeded in-memory simulation: network faults, crashes, invariant checks, replay by seed |
| `internal/shard` | Key to group hashing and group placement |
| `test/jepsen` | Docker cluster driver and nemesis: iptables, kill -9, pause, netem |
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
./bin/raftctl -addrs localhost:8003 -follower get user:1    # or answers itself
```

Kill whichever node is leading and the next command still works.

**Sharded:** pass the same `-shards` (and optionally `-replicas`) to every node. The client learns the shard count on its first request and keeps a leader per group.

```bash
./bin/raft-kv -id n1 ... -shards 6 -replicas 3    # every node, same numbers
./bin/raftctl members                              # also prints each group's leader
```

**Add or remove nodes live:**

```bash
./bin/raft-kv -id n4 -raft-addr :7004 -client-addr :8004 -metrics-addr :9104 -join -data data/n4 &
./bin/raftctl add-node n4 localhost:7004 localhost:8004
./bin/raftctl remove-node n2
./bin/raftctl members
```

![Adding and removing nodes on a live cluster](docs/images/membership.png)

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
| `raft_term{group}`, `raft_is_leader{group}` | Current term and whether this node leads, per raft group |
| `raft_commit_index`, `raft_last_index`, `raft_snapshot_index` | Where the log is |
| `raft_term_changes_total` | Elections, as seen by this node |
| `kv_requests_total{op,status}` | Requests by operation and outcome |
| `kv_request_duration_seconds{op}` | Latency histogram |

`make cluster-up` also starts Grafana on [localhost:3000](http://localhost:3000) with a provisioned dashboard, here during a leader kill and restart under load: leadership moves from n1 to n2, the term goes up once, and n1 catches up through a snapshot when it comes back.

![Grafana dashboard during a leader kill and restart](docs/images/grafana.png)

Prometheus loads alert rules from [`deploy/alerts.yml`](deploy/alerts.yml), each with a promtool unit test (`make alerts-test`, also in CI):

| Alert | Fires when |
|---|---|
| `RaftNoLeader` | A raft group has had no leader for 10s |
| `RaftTwoLeaders` | Two nodes have claimed the same group for a minute |
| `RaftElectionStorm` | More than 5 new terms in 5 minutes |
| `RaftFollowerLagging` | A node is over 1000 entries behind for a minute |
| `RaftNodeDown` | A node stops answering scrapes |
| `KVSlowWrites` | p99 write latency above 500 ms |
| `KVErrors` | Over 5% of requests failing |

## Jepsen-style tests

The fault and simulation suites run everything in one process with a fake network. `make jepsen` takes away that shortcut: five real `raft-kv` processes in Docker containers, clients on the host, and a nemesis that breaks things the way production breaks them.

| Fault | How |
|---|---|
| Network partition, random majority vs minority | `iptables` DROP rules on both ends of every cut link |
| Leader cut off while clients can still reach it | Same, around the current leader only |
| Crash with no cleanup | `docker kill -s KILL`, then `docker start` from what reached disk |
| Leader frozen mid-flight | `docker pause` for up to 2.5 seconds, long enough for a new election, then it wakes up still thinking it leads |
| Slow, jittery links | `tc netem` delay on one node |

It runs twice, once with plain ReadIndex and once with leases plus follower reads, and porcupine checks every history. Each run also writes an HTML view of the history with the nemesis events to `test/jepsen/out/`, and CI uploads it.

![make jepsen output](docs/images/jepsen.png)

To make sure it can fail, I built an image with the lease 20x too long. The frozen-leader fault found it in the first minute: the old leader woke up, still inside its oversized lease, and answered a read with a value that had already been overwritten.

![Porcupine pointing at the stale read](docs/images/jepsen-broken-lease.png)

Containers share one kernel clock, so this can't test clock drift between machines. That is the one assumption leases make that none of the tests here can break.

## Tests and benchmarks

```bash
make race          # every test with the race detector
make chaos         # the full fault injection suite, about 30 seconds
make sim           # 50 seeded simulations, SIM_SEEDS=500 make sim for a long soak
make jepsen        # real containers and network cuts, needs Docker
make fuzz          # each fuzz target for 30s, FUZZTIME=10m make fuzz for longer
make alerts-test   # promtool unit tests for the alert rules
./bench/run.sh     # 3 and 5 node clusters at 4, 16 and 64 clients
./bench/reads.sh   # read heavy, ReadIndex vs lease vs follower reads
./bench/shards.sh  # 1 to 8 raft groups on 3 nodes
./bench/scaleout.sh # docker, CPU capped nodes, with and without placement
python3 bench/plot.py
```

## Notes from building it

- **Prometheus found a bug the tests missed.** After a killed leader restarted under load, the term jumped from 2 to 18 and leadership changed twice. The restarted node couldn't reach the leader yet, kept starting elections with higher terms, and deposed a healthy leader. Pre-vote and a shorter gRPC reconnect backoff fixed it, and `TestRejoinDoesNotDisrupt` now fails without pre-vote.
- **Simulation runs hundreds of clusters a minute.** No gRPC, no real disk, every fault decision from one seed, and a failing run prints the command that replays it. The one thing it can't pin down is Go's goroutine scheduler, so a seed replays the same faults, timing choices and workload rather than the exact same thread interleaving.
- **The first chaos test was too gentle.** Breaking reads on purpose only got caught reliably once the nemesis started isolating the current leader specifically. A checker that never fails proves nothing, so I tested it.
- **The fault tests caught a shutdown race.** The store could close while committed entries were still being applied to it. Ordinary tests shut down calmly and never hit it.
- **Group commit first made tail latency worse.** The leader held its main lock while waiting on fsync, which stalled heartbeats and reads behind the disk. Moving the fsync off the lock, with an epoch check so a stale batch can never overwrite a newer log, fixed it.
- **Membership changes found two bugs on day one.** A `-join` node given its own address thought it was a one-node cluster and elected itself. And ReadIndex read the peer list after releasing a lock, which was only safe while the config never changed. The live test and the simulator caught one each.
- **Leases needed a fix nobody talks about.** A follower that acks the leader, crashes and restarts right away has forgotten it was vouching for a lease, and can vote in a new leader while the old one still serves reads. With leases on, a node now holds its vote for one election timeout after starting. I also made the lease too long on purpose to check that the simulator notices, and it does.
- **The Docker setup found an address bug.** Nodes started without `-advertise-raft` listed themselves as `localhost:7000`. Harmless until the first membership change, which writes the leader's own view into the replicated config, after which every follower would dial itself to reach the leader. The server now refuses to start with a localhost address when its peers are elsewhere, and both compose files pass real addresses.
- **The first sharding benchmark said sharding was useless.** Eight groups on three nodes were slower than one. They were right for that setup: every node still did every write. The gain only showed up once groups were placed on a subset of the nodes, which is the whole point of Multi-Raft and the part I'd skipped.
- **The fuzzer found two holes in a minute.** A follower trusted the index on each incoming entry, so a request whose entries didn't line up left gaps in its log. And a request from a newer term could make a follower drop entries it had already committed. A correct leader never sends either, but a follower shouldn't need the leader to be correct to keep its own log intact. Both are now refused, and the failing inputs live in the fuzz corpus.
- **An empty key was a poison pill.** Nothing checked keys, and the storage engine rejects empty ones. A single `put ""` would get committed, then stop every node that applied it, after every restart. Now the server refuses it, and the state machine skips any key it can't store, the same way on every node, so a bad entry already in a log can't do this either.
- **A restarted container took 8 seconds to rejoin.** Locally it took one. Three separate things were going on. A slow follower got the same batch over and over, because the RPC timeout was a heartbeat. A killed container never sends a FIN, so peers kept writing into a dead connection. And gRPC's default DNS resolver backs off after failed lookups while the container has no DNS record. Real RPC timeouts, keepalive pings and the passthrough resolver brought it under a second.
- **The obvious commit rule is wrong.** Committing as soon as a majority has an entry looks right and isn't. Getting this one right meant reading figure 8 of the paper several times.

## Known limitations

- **No learners.** A new node votes as soon as it's added, before it has caught up. Adding it as a non-voting learner first would avoid a short dip in availability on small clusters.
- **Addresses are part of the replicated config.** A node that comes back on a different address needs a remove and add, same as etcd.
- **One AppendEntries in flight per follower.** Batching is in, pipelining several requests per follower is not.
- **No resharding.** The shard count is fixed when the cluster is created and pinned in each data dir. Changing it would mean moving keys between groups, which needs a split protocol.
- **Placement is static.** It's computed from the peer list at startup. Membership changes still work per group, but the cluster doesn't move groups around on its own, and there's no leader balancing, so one node can end up leading more groups than the others.
- **No cross-shard transactions.** Each key is linearizable, but a write to two keys in different groups is two independent writes.
- **Leases trust clocks.** They assume clock rates on different nodes stay close, which holds on normal hardware but not under a badly misbehaving VM clock. That's why they're off by default.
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
