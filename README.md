# raft-kv

a key-value store in go that stays consistent across nodes using raft.

i'm building this to actually understand how consensus works instead of just reading the paper. the idea: run 3 or 5 nodes, one gets elected leader, every write has to reach a majority before it's acked, and the cluster should keep working when i kill nodes or cut the network.

## stack

- go
- grpc + protobuf for node-to-node and client calls
- badgerdb for storage
- `go test -race` + my own fault injection harness
- docker compose + prometheus

## layout

```
cmd/server         runs one node
cmd/client         raftctl, small cli
proto/             grpc definitions
internal/raft      election, replication, commit
internal/storage   term, vote, log on disk
internal/kv        state machine + snapshots
internal/transport grpc between nodes
internal/server    client api, redirect to leader
internal/metrics   prometheus stuff
test/fault         kill / partition harness
deploy/            compose + prometheus config
bench/             load tests
docs/              design notes
```

## todo

- [ ] protobuf + grpc
- [ ] leader election
- [ ] log replication
- [ ] kv state machine
- [ ] client api + leader redirect
- [ ] persistence + snapshots
- [ ] fault injection tests
- [ ] docker compose + metrics
- [ ] benchmarks + writeup

## refs

- [raft paper (extended version)](https://raft.github.io/raft.pdf)
- [raft.github.io](https://raft.github.io/)
