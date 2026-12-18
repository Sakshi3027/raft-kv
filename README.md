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
- [ ] fault injection tests
- [ ] docker compose + metrics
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
