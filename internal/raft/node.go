// Package raft implements leader election, log replication and commit.
package raft

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	switch s {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}

type Config struct {
	ID    string
	Peers []string // ids of the other nodes, not including ID

	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	MaxBatch           int // max entries per AppendEntries, 0 = no limit

	// LeaseReads lets the leader answer reads without a heartbeat round
	// while it holds a lease, see lease.go. off by default because it
	// assumes clocks don't drift apart by more than LeaseSafety.
	LeaseReads bool

	// RPCTimeout bounds an AppendEntries that carries entries. it has to
	// cover a follower writing and fsyncing a whole batch, which can take a
	// lot longer than a heartbeat. empty heartbeats still use HeartbeatInterval.
	RPCTimeout time.Duration

	// Group is this node's raft group when one process hosts several. it's
	// stamped on every rpc so the receiving side knows which node it's for.
	Group       uint32
	LeaseSafety float64 // fraction of ElectionTimeoutMin the lease lasts, default 0.9

	// Rand picks election timeouts. nil = the global source. the simulator
	// passes a seeded one so a run's timing choices replay from its seed.
	Rand *rand.Rand

	Storage Storage // nil = nothing survives a restart

	// Members is the starting config with addresses. nil = ID + Peers.
	Members []*raftpb.Member
	// Join means start with no config at all and wait to be added by a
	// leader (raftctl add-node). such a node never starts an election on
	// its own until it sees itself in a config.
	Join bool
	// OnMembership is called with n.mu held whenever the config changes,
	// so the server can update addresses. must not call back into raft.
	OnMembership func([]*raftpb.Member)
}

func DefaultConfig(id string, peers []string) Config {
	return Config{
		ID:                 id,
		Peers:              peers,
		ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
		MaxBatch:           512,
		RPCTimeout:         time.Second,
	}
}

type Node struct {
	mu    sync.Mutex
	cfg   Config
	trans Transport

	state       State
	currentTerm uint64
	votedFor    string // "" = haven't voted this term
	leaderID    string

	// entries after the snapshot, see log.go
	log []*raftpb.LogEntry

	snapIndex   uint64 // last index covered by the snapshot
	snapTerm    uint64
	snapData    []byte // kept around so the leader can send it to slow followers
	pendingSnap []byte // snapshot the state machine hasn't loaded yet

	commitIndex uint64 // highest index known to be on a majority
	lastApplied uint64 // highest index handed to applyCh

	persistedIndex uint64 // highest index on our own disk
	persistKick    chan struct{}
	diskMu         sync.Mutex    // serializes log writes, see diskWrite
	diskEpoch      atomic.Uint64 // bumped when the log changes in a way that voids pending writes

	applyCh   chan ApplyMsg
	applyCond *sync.Cond

	members     []*raftpb.Member // current config, see membership.go
	configIndex uint64           // index of the entry that set it, 0 = snapshot or bootstrap
	snapMembers []*raftpb.Member // config as of the snapshot

	// leader only, reset on every election win
	nextIndex  map[string]uint64 // next entry to send each peer
	matchIndex map[string]uint64 // highest entry known to be on each peer
	kicks      map[string]chan struct{}
	peerAck    map[string]time.Time // when we sent the last AppendEntries each peer answered, for the lease

	electionDeadline  time.Time
	lastLeaderContact time.Time // last valid AppendEntries/InstallSnapshot, for pre-vote
	preVoteRound      uint64

	stopped bool
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

func NewNode(cfg Config, trans Transport) *Node {
	n := &Node{
		cfg:         cfg,
		trans:       trans,
		state:       Follower,
		stopCh:      make(chan struct{}),
		applyCh:     make(chan ApplyMsg, 64),
		persistKick: make(chan struct{}, 1),
	}
	n.applyCond = sync.NewCond(&n.mu)
	n.members = n.bootstrapMembers()
	return n
}

// Start loads any saved state and starts the timers
func (n *Node) Start() error {
	if err := n.load(); err != nil {
		return err
	}
	n.mu.Lock()
	n.resetElectionTimer()
	if n.cfg.LeaseReads {
		// we might have acked a leader right before a crash, and that ack
		// could be holding up its lease. don't hand out votes until the
		// lease would have run out anyway.
		n.lastLeaderContact = time.Now()
	}
	n.mu.Unlock()

	n.wg.Add(3)
	go n.runElectionTimer()
	go n.runApplier()
	go n.runPersister()
	return nil
}

func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	// set under the lock so becomeLeader can't wg.Add after we start waiting
	n.stopped = true
	close(n.stopCh)
	n.applyCond.Broadcast()
	n.mu.Unlock()
	n.wg.Wait()
}

// Status is a snapshot of the node, mostly for tests and metrics.
type Status struct {
	ID          string
	State       State
	Term        uint64
	Leader      string
	CommitIndex uint64
	LastIndex   uint64
	SnapIndex   uint64
}

func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID:          n.cfg.ID,
		State:       n.state,
		Term:        n.currentTerm,
		Leader:      n.leaderID,
		CommitIndex: n.commitIndex,
		LastIndex:   n.lastIndex(),
		SnapIndex:   n.snapIndex,
	}
}

// caller holds n.mu
func (n *Node) becomeFollower(term uint64) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
		n.leaderID = ""
		n.persistState()
	}
	if n.state == Leader {
		n.flushLog() // a follower's log is always fully on disk
		n.diskEpoch.Add(1)
	}
	n.state = Follower
}

func (n *Node) lastLogIndexAndTerm() (uint64, uint64) {
	last := n.lastIndex()
	return last, n.termAt(last)
}

// majority of the whole cluster, including this node
