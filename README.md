# raft-kv

[![ci](https://github.com/Sakshi3027/raft-kv/actions/workflows/ci.yml/badge.svg)](https://github.com/Sakshi3027/raft-kv/actions/workflows/ci.yml)

a key-value store in go that stays consistent across nodes using raft.

i'm building this to actually understand how consensus works instead of just reading the paper. the idea: run 3 or 5 nodes, one gets elected leader, every write has to reach a majority before it's acked, and the cluster should keep working when i kill nodes or cut the network.

## stack

- go
- grpc + protobuf for node-to-node and client calls
- badgerdb for storage
- `go test -race` + my own fault injection harness
- docker compose + prometheus

## quickstart

needs go 1.26+.

```
make cluster          # 3 nodes on localhost, ctrl-c to stop
```

in another terminal:

```
go build -o bin/raftctl ./cmd/client
./bin/raftctl put user:1 sakshi
./bin/raftctl get user:1
./bin/raftctl delete user:1
```

you can point raftctl at any node (`-addrs localhost:8003`), followers just send it to the leader. kill whichever node is leader and the next command still works, the other two elect a new one in a few hundred ms.

## demo

![cluster startup](docs/images/cluster-startup.png)

n2 wins the first election, the client finds it on its own, and the get through n3 (a follower) still returns the right value.

## how a request flows

- **write**: client -> leader -> appended to the leader's log -> sent to followers -> once a majority has it, it's committed -> applied to badger -> client gets OK
- **read**: no log entry. the leader checks with a majority that it's still leader (readindex), waits until its store has applied up to that point, then reads. this is what stops a partitioned old leader from returning stale data
- **follower gets a request**: replies NOT_LEADER with the leader's address, client retries there

## run with docker

```
make cluster-up       # builds the image, starts n1-n3 + prometheus
go build -o bin/raftctl ./cmd/client
./bin/raftctl put user:1 sakshi
make cluster-logs
make cluster-down     # stops everything and deletes the volumes
```

each node has its own volume, so `docker compose -f deploy/docker-compose.yml stop n2` then `start n2` brings it back from disk and it catches up.

## metrics

every node serves `/metrics` (and `/healthz`). in docker that's localhost:9101-9103, locally with `make cluster` too. prometheus is on [localhost:9090](http://localhost:9090).

| metric | what |
| --- | --- |
| `raft_term` | current term |
| `raft_is_leader` | 1 on the leader, 0 everywhere else |
| `raft_commit_index`, `raft_last_index`, `raft_snapshot_index` | where the log is |
| `raft_term_changes_total` | goes up every time the node moves to a new term, so elections |
| `kv_requests_total{op,status}` | requests by get/put/delete and ok/not_leader/timeout |
| `kv_request_duration_seconds{op}` | latency histogram |

some queries worth graphing: `raft_is_leader`, `raft_term`, `sum by (op) (rate(kv_requests_total{status="ok"}[10s]))`, and `histogram_quantile(0.99, sum by (le) (rate(kv_request_duration_seconds_bucket{op="put"}[10s])))`.

real prometheus, compose cluster under load. the leader container gets `docker kill`ed and started again 30s later: one leader change, throughput dips for a moment and recovers.

![prometheus](docs/images/metrics.png)

![raw metrics](docs/images/metrics-curl.png)

### the bug the graphs found

the first time I ran that exact test, `raft_term` jumped from 2 to 18 when the old leader came back, and leadership flipped twice. nothing in the tests had caught it. what happened: the restarted node couldn't hear the leader yet (grpc was still backing off on the reconnect), so it kept timing out and starting elections, each one with a higher term. when its vote requests finally landed, the healthy leader saw the higher term and stepped down.

fix was pre-vote (raft thesis 9.6): before bumping its term a node asks "would you vote for me?", and anyone who heard from a leader recently says no. plus a shorter grpc reconnect backoff between peers. there's a test for it now (`TestRejoinDoesNotDisrupt`), which fails without pre-vote.

![before and after pre-vote](docs/images/prevote-before-after.png)

## failure testing

`test/fault` runs real nodes (raft + kv + grpc + badger on disk) in one process, with a fake network in between that can drop, delay and partition raft messages. nodes can be killed and restarted from their data dir.

```
make chaos
```

- **leader crash during writes**: 4 clients write nonstop, the leader gets `kill`ed twice. every write that got an OK has to be readable after
- **isolated leader**: the old leader still thinks it's in charge but can't commit or serve reads, the other two elect someone new, and once healed it steps down and its uncommitted write is gone
- **2 vs 3 partition**: only the majority side makes progress, minority catches up after heal
- **lossy network**: 10% drops + random latency, still works
- **chaos**: 5 clients hit 4 keys while a nemesis randomly kills, restarts, partitions and isolates the leader for ~12s. every op gets recorded and the whole history is checked for linearizability with [porcupine](https://github.com/anishathalye/porcupine). also checks there were never two leaders in the same term

I sanity checked the checker by breaking reads on purpose (skipping readindex): it flags the history as not linearizable. these tests also caught a real shutdown race where the store got closed while the apply loop was still writing to it.

killing the leader of a live cluster, writes pause for ~250ms while n3 gets elected and then keep going:

![failover](docs/images/failover.png)

![chaos tests](docs/images/chaos-tests.png)

## what's on disk

each node keeps two badger dbs under `-data`:

- `raft/` term, vote, log and the latest snapshot. written before the node replies to anything, so a crash can't make it forget a vote or an acked entry
- `kv/` the actual data. this one gets wiped on start and rebuilt from the snapshot + the log after it, so a restart can't double-apply anything

every `-snapshot-every` entries (default 1000) the kv state gets snapshotted and the raft log before that point is deleted. a follower that's been down long enough to need deleted entries gets the snapshot instead (InstallSnapshot).

## layout

```
cmd/server         runs one node
cmd/client         raftctl, small cli
client/            go client lib (finds the leader, retries)
proto/             grpc definitions
internal/raft      election, replication, commit
internal/storage   term, vote, log on disk
internal/kv        state machine + snapshots
internal/transport grpc between nodes
internal/server    client api, redirect to leader
internal/metrics   prometheus stuff
test/fault         kill / partition harness
test/integration   real grpc nodes on localhost
deploy/            compose + prometheus config
bench/             load tests
docs/              design notes
```

## todo

- [x] protobuf + grpc
- [x] leader election
- [x] log replication
- [x] kv state machine
- [x] client api + leader redirect
- [x] persistence + snapshots
- [x] fault injection tests
- [x] docker compose + metrics
- [ ] benchmarks + writeup

## regenerating protos

```
make proto
```

needs `protoc` (or `pip install grpcio-tools`), plus:

```
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
```

## refs

- [raft paper (extended version)](https://raft.github.io/raft.pdf)
- [raft.github.io](https://raft.github.io/)
