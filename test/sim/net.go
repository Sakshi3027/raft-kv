// Package sim runs whole raft-kv clusters in memory, with no grpc and no
// real disk, and drives them with faults picked from a single seed. it's
// fast enough to run hundreds of seeds, and any failing seed can be
// replayed with -seed.
package sim

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

var errDropped = errors.New("sim: dropped")

// Network routes raft rpcs between in-memory nodes. every decision (drop,
// delay, duplicate) comes from one seeded rng.
type Network struct {
	mu      sync.Mutex
	rng     *rand.Rand
	nodes   map[string]*raft.Node // nil = crashed
	blocked map[[2]string]bool

	dropRate float64
	dupRate  float64 // deliver a request twice, handlers must not care
	maxDelay time.Duration
}

// SetFaults changes how hostile the network is. safe to call any time.
func (n *Network) SetFaults(drop, dup float64, maxDelay time.Duration) {
	n.mu.Lock()
	n.dropRate, n.dupRate, n.maxDelay = drop, dup, maxDelay
	n.mu.Unlock()
}

func NewNetwork(rng *rand.Rand) *Network {
	return &Network{rng: rng, nodes: map[string]*raft.Node{}, blocked: map[[2]string]bool{}}
}

func (n *Network) set(id string, node *raft.Node) {
	n.mu.Lock()
	n.nodes[id] = node
	n.mu.Unlock()
}

func (n *Network) Partition(a, b []string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, x := range a {
		for _, y := range b {
			n.blocked[[2]string{x, y}] = true
			n.blocked[[2]string{y, x}] = true
		}
	}
}

func (n *Network) Heal() {
	n.mu.Lock()
	n.blocked = map[[2]string]bool{}
	n.mu.Unlock()
}

type plan struct {
	target *raft.Node
	delay  time.Duration
	dup    bool
}

func (n *Network) route(from, to string) (plan, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	target := n.nodes[to]
	if target == nil || n.nodes[from] == nil || n.blocked[[2]string{from, to}] {
		return plan{}, errDropped
	}
	if n.rng.Float64() < n.dropRate {
		return plan{}, errDropped
	}
	p := plan{target: target}
	if n.maxDelay > 0 {
		p.delay = time.Duration(n.rng.Int64N(int64(n.maxDelay)))
	}
	p.dup = n.rng.Float64() < n.dupRate
	return p, nil
}

// replyLost decides if the answer gets lost on the way back
func (n *Network) replyLost(from, to string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.blocked[[2]string{to, from}] || n.rng.Float64() < n.dropRate
}

type transport struct {
	net  *Network
	from string
}

func send[Req, Resp any](ctx context.Context, t transport, to string, req Req, handle func(*raft.Node, Req) Resp) (Resp, error) {
	var zero Resp
	p, err := t.net.route(t.from, to)
	if err != nil {
		return zero, err
	}
	if p.delay > 0 {
		select {
		case <-time.After(p.delay):
		case <-ctx.Done():
			return zero, ctx.Err()
		}
	}
	resp := handle(p.target, req)
	if p.dup {
		resp = handle(p.target, req) // second copy wins, the first one's reply is "lost"
	}
	if t.net.replyLost(t.from, to) {
		return zero, errDropped
	}
	return resp, nil
}

func (t transport) RequestVote(ctx context.Context, to string, req *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	return send(ctx, t, to, req, (*raft.Node).HandleRequestVote)
}

func (t transport) AppendEntries(ctx context.Context, to string, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	return send(ctx, t, to, req, (*raft.Node).HandleAppendEntries)
}

func (t transport) InstallSnapshot(ctx context.Context, to string, req *raftpb.InstallSnapshotRequest) (*raftpb.InstallSnapshotResponse, error) {
	return send(ctx, t, to, req, (*raft.Node).HandleInstallSnapshot)
}

func (t transport) ReadIndex(ctx context.Context, to string, req *raftpb.ReadIndexRequest) (*raftpb.ReadIndexResponse, error) {
	return send(ctx, t, to, req, func(n *raft.Node, r *raftpb.ReadIndexRequest) *raftpb.ReadIndexResponse {
		return n.HandleReadIndex(ctx, r)
	})
}
