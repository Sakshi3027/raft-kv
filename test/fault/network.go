// Package fault is a test harness that runs real nodes in one process and
// breaks the network between them: drops, delays, partitions, crashes.
package fault

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

var ErrDropped = errors.New("fault: message dropped")

// Network decides what happens to every raft message between nodes.
// links are directed, so one-way partitions are possible too.
type Network struct {
	mu       sync.Mutex
	blocked  map[[2]string]bool
	dropRate float64
	minLat   time.Duration
	maxLat   time.Duration
}

func NewNetwork() *Network {
	return &Network{blocked: map[[2]string]bool{}}
}

// Partition cuts every link between a and b, both directions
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

// Isolate cuts id off from everyone in all
func (n *Network) Isolate(id string, all []string) {
	var rest []string
	for _, x := range all {
		if x != id {
			rest = append(rest, x)
		}
	}
	n.Partition([]string{id}, rest)
}

// Heal removes all partitions. drop rate and latency stay as they are.
func (n *Network) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked = map[[2]string]bool{}
}

func (n *Network) SetDropRate(p float64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dropRate = p
}

// SetLatency adds a random delay in [min, max] to every message. different
// delays on concurrent messages is also how reordering happens.
func (n *Network) SetLatency(min, max time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.minLat, n.maxLat = min, max
}

func (n *Network) Blocked(from, to string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.blocked[[2]string{from, to}]
}

func (n *Network) decide(from, to string) (deliver bool, delay time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.blocked[[2]string{from, to}] {
		return false, 0
	}
	if n.dropRate > 0 && rand.Float64() < n.dropRate {
		return false, 0
	}
	delay = n.minLat
	if n.maxLat > n.minLat {
		delay += rand.N(n.maxLat - n.minLat)
	}
	return true, delay
}

// Transport wraps a real raft.Transport and runs every call through the
// network first. a reply can get lost too, not just the request.
type Transport struct {
	Net   *Network
	From  string
	Inner raft.Transport
}

func call[Req, Resp any](ctx context.Context, t *Transport, peer string, req Req,
	send func(context.Context, string, Req) (Resp, error)) (Resp, error) {
	var zero Resp
	ok, delay := t.Net.decide(t.From, peer)
	if !ok {
		return zero, ErrDropped
	}
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return zero, ctx.Err()
		}
	}
	resp, err := send(ctx, peer, req)
	if err != nil {
		return zero, err
	}
	// the peer handled it, but we might never hear back
	if ok, _ := t.Net.decide(peer, t.From); !ok {
		return zero, ErrDropped
	}
	return resp, nil
}

func (t *Transport) RequestVote(ctx context.Context, peer string, req *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	return call(ctx, t, peer, req, t.Inner.RequestVote)
}

func (t *Transport) AppendEntries(ctx context.Context, peer string, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	return call(ctx, t, peer, req, t.Inner.AppendEntries)
}

func (t *Transport) InstallSnapshot(ctx context.Context, peer string, req *raftpb.InstallSnapshotRequest) (*raftpb.InstallSnapshotResponse, error) {
	return call(ctx, t, peer, req, t.Inner.InstallSnapshot)
}

func (t *Transport) ReadIndex(ctx context.Context, peer string, req *raftpb.ReadIndexRequest) (*raftpb.ReadIndexResponse, error) {
	return call(ctx, t, peer, req, t.Inner.ReadIndex)
}

var _ raft.Transport = (*Transport)(nil)
