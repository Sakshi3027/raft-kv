# raft-kv design notes

why things are built the way they are, what I traded away, and what I'd change next.

![architecture](images/architecture.png)

## goals

- a key-value store that stays correct when nodes crash, restart, or get cut off from each other
- linearizable reads and writes: every client sees one history, as if there was a single copy of the data
- raft written from scratch (no hashicorp/raft or etcd/raft) so every rule is something I had to get right myself
- prove it with tests that try to break it, not just tests that check the happy path

non-goals for now: membership changes, multi-region, transactions across keys, auth.

## the pieces

| package | job |
| --- | --- |
| `internal/raft` | elections, pre-vote, replication, commit, ReadIndex, snapshots |
| `internal/storage` | term, vote, log and snapshot on BadgerDB, synced writes |
| `internal/kv` | the state machine: applies committed commands to a second BadgerDB, snapshots itself |
| `internal/transport` | node to node gRPC (RequestVote, AppendEntries, InstallSnapshot) |
| `internal/server` | client facing gRPC api, leader redirect, metrics per request |
| `internal/metrics` | prometheus gauges and histograms |
| `client` | finds the leader, retries, dedups retried writes |
| `test/fault` | in-process cluster on a fake network that drops, delays and partitions |

raft doesn't know anything about keys. log entries carry opaque bytes, and the kv layer decodes them. that made raft testable on its own and kept the state machine swappable.

## write path

1. the client sends Put to whatever node it knows. a follower answers NOT_LEADER with the leader's address
2. the leader appends the command to its log and writes it to disk
3. AppendEntries goes to every follower in parallel. each follower checks its log matches at prevLogIndex/prevLogTerm, writes the entries to disk, then acks
4. once a majority has an entry from the leader's current term, the leader advances commitIndex
5. the applier hands committed entries to the state machine in order. the server waits for the entry to be applied, checks the term in that slot is still the one it proposed in, and only then answers OK

that last term check matters. if the leader loses leadership before its entry commits, a different leader's entry can end up at the same index. waiting for "index N applied" alone would wrongly report success.

if a follower's log doesn't match, it replies with the term it has at that index and the first index of that term. the leader skips back a whole term at once instead of one entry per round trip.

## the commit rule (section 5.4.2)

a leader only counts replicas for entries from its own term. an entry from an older term can sit on a majority and still be overwritten by a later leader (figure 8 in the paper). older entries get committed indirectly, when an entry from the current term after them commits.

## read path

reads don't go through the log, but they still can't be served from local state blindly. a leader that was partitioned away still thinks it's the leader and would happily return stale data.

so reads use ReadIndex:

1. note the current commitIndex
2. send a heartbeat round and wait for a majority to answer in the current term. now we know we were the leader at the moment we noted the index
3. wait until the state machine has applied up to that index
4. read

a brand new leader can't do this right away. its commitIndex might be behind what the previous leader acked, because it only learns what's committed once something from its own term commits. that's why every new leader appends an empty entry as soon as it wins. ReadIndex waits for that entry to commit before serving anything.

the trade-off: every read costs one heartbeat round trip (batched, so many reads share one round, but it's still a round trip).

### leader leases (opt-in, `-lease-reads`)

thesis section 6.4.1. the leader remembers when it *sent* each AppendEntries that a follower acked. take the time of the quorum-th most recent ack, add ElectionTimeoutMin x 0.9, and that's when the lease runs out. until then it answers reads straight from commitIndex, no round trip.

why it's safe: a follower that acked at time t won't vote for anyone else until t + ElectionTimeoutMin (the vote guard in rpc.go ignores RequestVote with a higher term while a live leader is heard from). so no new leader can exist before the lease runs out. using the send time instead of the receive time makes it a bit shorter than it could be, never longer.

two things it depends on:

- **clock rates.** the leader and followers measure the same window on different clocks. the 0.9 factor covers normal drift, not a clock that jumps.
- **restarts.** a follower that acks, crashes and restarts has forgotten that it was holding up a lease. so with leases on, a node treats startup as if it just heard from a leader and won't vote for one election timeout. `TestRestartedNodeHoldsVotesUnderLeases` covers it.

the simulator picks leases on or off per seed. with the lease made 20x too long on purpose, it flags non-linearizable histories, so the checks do see lease bugs.

### follower reads

a follower that gets a Get with `allow_follower` asks the leader for a read index over a small ReadIndex rpc. the leader runs the normal ReadIndex (or answers off its lease), the follower waits until it has applied that far and reads its own state machine. same guarantee as reading at the leader, just more nodes doing the work.

### numbers

![read modes](images/read-modes.png)

leases nearly double read throughput on a 90% read workload. follower reads are slower here, but that's this box: three nodes share two cores, so spreading reads only adds a hop. on separate machines they move load off the leader.

## batching and group commit

the first version spawned a goroutine per proposal per follower and fsynced every entry on its own. under load that meant thousands of tiny AppendEntries and one fsync per write.

now there's one replicator goroutine per follower while we're leader. Propose appends to the in-memory log and kicks the replicators, and each one sends everything the follower is missing in one request (capped at MaxBatch). with one request in flight per follower, whatever arrives while it's out goes in the next one, so batches grow with load on their own.

on the leader, the disk write happens in parallel with replication (raft thesis 10.2.1). a persister goroutine writes every entry proposed since its last write in one synced batch, and the leader only counts itself toward a majority once its own copy is on disk. followers still write before acking, but one AppendEntries is one synced write however many entries it carries. the test `TestGroupCommitBatchesWrites` proposes 500 entries concurrently and checks the leader did far fewer disk writes than that (it does single digits).

the persister fsyncs without holding the node's main lock, otherwise heartbeats and reads wait behind the disk (the first version did that, and tail latency got worse instead of better). log writes go through a separate disk lock, and anything that rewrites the log (truncation, stepping down, installing a snapshot) bumps an epoch so a batch the persister captured earlier gets dropped instead of written over the newer log.

result: up to 42% more throughput at 16 and 64 clients, about the same at 4 clients where there's nothing to batch.

![batching before and after](images/batching-before-after.png)

## persistence order

the rule is: write it down before telling anyone.

- term and vote are saved before replying to RequestVote and before starting an election. otherwise a node can vote, crash, come back and vote again in the same term, which is how you get two leaders
- log entries are saved before a follower acks AppendEntries and before the leader counts itself toward a majority
- raft storage uses synced writes. that's the main cost in the write path, which is why group commit matters

if a disk write fails, the node panics on purpose. continuing with state that might not be on disk can break safety, crashing and restarting from what is on disk can't.

## snapshots

every N applied entries (default 1000) the state machine serializes itself (all keys plus the client dedup table) and hands that to raft, which saves it and deletes the log up to that index. the order is: save snapshot, then delete log. a crash in between just leaves extra entries that get skipped on load.

a follower that needs entries that were already compacted gets InstallSnapshot instead. if its log has the entry the snapshot ends at with the same term, it keeps everything after it. otherwise it drops its whole log.

on restart the kv store is wiped and rebuilt from the latest snapshot plus the log after it. keeping the old store and replaying on top of it would mean applying some entries twice, which is wrong for deletes and overwrites. rebuilding is slower to start but always correct. snapshots are sent in one message, chunking is on the list.

## pre-vote

this one I didn't plan, the prometheus graphs found it. I killed the leader's container under load and started it again. `raft_term` jumped from 2 to 18 and leadership changed twice.

the restarted node couldn't hear the leader yet (gRPC was still backing off on the reconnect), so it timed out over and over, starting an election with a higher term every time. once its vote requests got through, the healthy leader saw the higher term and stepped down.

the fix is pre-vote from the raft thesis (section 9.6). before bumping its term, a node asks "would you vote for me?" without changing anyone's state. a node that heard from a leader recently says no. so a node that was cut off can't disrupt a cluster that's working fine. I also capped the gRPC reconnect backoff between peers so a restarted node hears from the leader quickly. `TestRejoinDoesNotDisrupt` covers it and fails without pre-vote.

## membership changes

one node at a time (raft thesis 4.1). the reason that works: a majority of the old config and a majority of the new config always share at least one node when they differ by one member, so the two can never elect different leaders for the same term. joint consensus handles arbitrary changes but is a lot more machinery for something an operator does one node at a time anyway.

the rules I ended up with:

- a config change is a log entry whose command is the full member list (ids plus raft and client addresses). it takes effect on a node as soon as it's in that node's log, committed or not. if a new leader truncates it away, the node goes back to the previous config
- the leader won't start a change until it has committed an entry in its own term (the bug in the original single-server rules: a change from the previous leader that's invisible to the new one could combine with a new change into two disjoint majorities), and won't start a second change until the first commits
- quorum, election votes, commit counting and ReadIndex all use the current config, never the startup flags
- a node started with `-join` has no config at all and never campaigns until it sees itself in one. removed nodes also stop campaigning, and pre-vote keeps them from disrupting anyone if they try
- a leader can remove itself. it keeps leading until the change commits, then steps down
- snapshots carry the config as of their last index (raft wraps the state machine's bytes in an envelope), so a node restored from a snapshot knows who's in the cluster
- addresses live in the config, so peers learn a new node's address from the log, not from flags. the flip side: restarting a node on a different address needs a remove and add, which is also how etcd does it

not done: learners. a new node votes as soon as it's added, while it may still be catching up. on a 3 node cluster that means quorum is briefly 3 of 4 with one of them behind. adding it as a non-voter until it's caught up is the fix.

the simulator's nemesis adds and removes nodes in the middle of the chaos, and the integration test replaces a node over real gRPC.

## multi-raft

one raft group has one leader, and every write goes through it and onto every node. past a point the only way to go faster is more groups.

- `-shards N` runs N raft groups in one process. each has its own log, badger dir, state machine, snapshots and leader. they share the grpc servers and the connections to peers. every raft rpc carries a `group` field and the receiving server hands it to that group's node.
- a key belongs to group `fnv32a(key) % N` (`internal/shard`). client and server use the same function. the client asks for N once and keeps a leader per group, so it doesn't bounce between leaders.
- `-replicas R` puts each group on R nodes: sort the node ids, group g goes on ids g..g+R-1 round robin. every node computes this from the same `-peers` list, so there's nothing to agree on at runtime. a node that doesn't host a key's group answers NOT_LEADER with a hint to one that does.
- membership changes are per group. `raftctl add-node` walks through every group one by one. adding a node that's already there is a no-op, so re-running after a failure is safe.
- the shard count is written to the data dir on first start. starting with a different count fails instead of silently sending keys to groups that never had them.

the benchmark that mattered: more groups on the same three nodes changes nothing, because every node still writes every entry. the same CPU budget per node on six nodes with groups of three is where throughput goes up and latency comes down.

what's missing: resharding (splitting a group), moving groups between nodes, leader balancing, and transactions across groups.

## exactly once writes

a client that times out doesn't know if its write happened, so it retries. without anything else that write could land twice. every write carries a random client id plus a sequence number, and the state machine keeps the highest sequence applied per client. a duplicate gets skipped. the table is part of the snapshot, so it survives restarts and catch-up.

## failure testing

`test/fault` runs real nodes (raft, kv, gRPC servers, BadgerDB on disk) in one process with a fake network between them. the network can drop messages, delay them, cut links in one direction and partition the cluster. nodes can be killed and restarted from their data dirs. a monitor samples every node and fails the test if two nodes ever led the same term.

the chaos test runs several clients against a few keys while a nemesis kills, restarts, partitions and isolates the leader at random. every operation is recorded with its start time, end time and result, then the whole history is checked for linearizability with [porcupine](https://github.com/anishathalye/porcupine). writes that timed out are recorded as open ended, since they might still take effect later.

to make sure the checker actually catches things, I broke reads on purpose (skipped ReadIndex). it flagged the history. that's also how I found the nemesis was too gentle at first: it only caught the bug reliably once it started isolating the current leader on purpose.

the harness also caught a real shutdown race: the kv store could be closed while the apply loop was still writing a committed entry into it.

## seeded simulation

the fault harness uses real gRPC and real disks, so it's slow and each run is a one-off. `test/sim` runs whole clusters in memory instead: raft nodes talk through an in-memory network, raft storage is in-memory badger that survives a "crash", and the kv store is thrown away on crash like the real server does.

every random choice comes from one seed: cluster size, drop and duplicate rates, message delays, which node crashes or gets partitioned and when, the client workload, and each node's election timeouts (`raft.Config.Rand`). a run takes a couple of seconds, so CI runs a fresh batch of seeds on every push, and `make sim` runs 50 locally.

each run checks:

- **election safety**: a monitor samples every node and fails the run if two nodes ever lead the same term
- **state machine safety**: every entry a node applies is recorded by index, and two nodes applying different entries at the same index fails the run
- **linearizability**: every client operation goes into a history checked by porcupine
- **recovery**: after the chaos, everything heals and every key has to be readable

a failing seed prints `go test ./test/sim -run TestSimulation -seed=<n> -v`. what it can't control is the Go scheduler: goroutines still interleave however the runtime decides. so a seed reproduces the same faults, timings and workload, not the identical execution. making it fully deterministic would mean running raft as a single-threaded state machine driven by a simulated clock, which is the next step if I wanted that.

breaking reads on purpose (skipping ReadIndex) gets caught by roughly half the seeds.

## jepsen-style tests

`test/fault` and `test/sim` both cheat a little: everything is one Go process, the "network" is a function call, and a crash is a goroutine being cancelled. `test/jepsen` (behind the `jepsen` build tag, `make jepsen`) runs five real server processes in Docker on their own bridge network and breaks them from the outside:

- partitions are `iptables` DROP rules on both ends of a link, so packets really vanish and gRPC sees real timeouts
- crashes are `docker kill -s KILL`, restarts come back from whatever made it to the container's disk
- `docker pause` freezes a leader for up to 2.5s. that's the classic lease killer: a process stopped by GC or a hypervisor wakes up and carries on as if no time passed
- `tc netem` adds delay and jitter to one node

clients run on the host and record every op. timed out writes stay open-ended in the history (they might still land). after the nemesis stops, everything is healed, every key is read once more, and porcupine checks the lot. the HTML view porcupine produces, with nemesis events annotated, goes to `test/jepsen/out/`.

with the lease deliberately 20x too long, a paused leader serves a stale read and the check fails within a minute. with the real lease it passes, because a resumed leader's lease is measured against the real clock, which kept going while it was frozen.

what it still can't do: containers share the host kernel's clock, so there's no clock skew between nodes, and the network is one Linux bridge.

## fuzzing

`make fuzz` runs four Go fuzz targets:

- `FuzzAppendEntries` builds a sequence of AppendEntries from the fuzzer's bytes (any term, any prevLogIndex, entries that may or may not line up) and checks after each one that the follower's log is still consecutive, terms never go down, commitIndex stays inside the log and never moves back, and a "yes" really means the entries are there
- `FuzzUnwrapSnapshot` checks the snapshot envelope never panics and round trips
- `FuzzApply` checks that any command a client could get into the log applies without an error, because an error there stops every node on the same entry forever
- `FuzzRestore` checks any decodable snapshot restores, and snapshot -> restore -> snapshot is stable

what they found, all fixed and kept in `testdata/fuzz` so they run as regular tests:

1. entries whose indexes don't follow prevLogIndex left holes in the log. the handler now refuses requests that aren't well formed
2. a newer-term request could truncate committed entries. the follower now refuses that instead. a correct leader never asks (leader completeness), so this only bites with a bug somewhere else, which is exactly when you want it
3. an empty key, or one over the storage engine's limit, made apply fail. that's a poison pill: committed, so every node applies it, fails, restarts, replays, fails again. the server validates keys now, and the state machine skips unstorable keys the same way on every node

## the slow rejoin

in Docker a node killed under load took 7 to 10 seconds to hear from the leader again after it restarted, against about one second with local processes. debug logging on the leader showed three things stacked up:

- AppendEntries with entries had the heartbeat interval (50ms) as its timeout. a follower writing a 512 entry batch takes longer, so the leader gave up, the follower had done the work anyway, and the same batch went out again. `TestSlowFollowerCatchesUp` reproduces it. batches now get `RPCTimeout` (1s), and snapshot timeouts grow with snapshot size
- a killed container's network namespace just disappears, so peers never see a FIN or RST and keep writing into a dead TCP connection until retransmits give up. grpc keepalive pings (2s, with a matching server policy) close it
- while the container is down, Docker's DNS has no record for it. grpc's default `dns` resolver backs off after failed lookups, and after 30s down the next lookup was seconds away. dialing with `passthrough:///` resolves the name fresh on every connect attempt

after all three: under a second, five runs out of five.

## observability

each node exports term, leadership, commit/last/snapshot index (all labelled by raft group) and request counts and latency. `deploy/grafana` provisions a dashboard (generated from `gen.py`, so it's reviewable as code) and `deploy/alerts.yml` has the alert rules, each with a promtool unit test in `alerts_test.yml`. the one I'd page on is `RaftNoLeader`: a group with no leader is down for its keys, everything else is a ticket.

## benchmarks

![benchmarks](images/benchmarks.png)

all nodes on one 2 core VM, so treat these as relative, not absolute. 3 nodes beats 5 at every client count, because every write needs 3 acks instead of 2 and every node is fighting for the same two cores. with real machines the gap would be smaller but the direction holds: a bigger cluster buys more fault tolerance with latency. results are in `bench/results/`, rerun with `./bench/run.sh` and `python3 bench/plot.py`.

## what I'd do next

- **learners**, so a new node catches up before it votes
- **group splits and leader balancing** for multi-raft
- **pipelining**: more than one AppendEntries in flight per follower
- **chunked snapshots** so a big state doesn't go in one gRPC message
