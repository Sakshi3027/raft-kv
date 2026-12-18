package raft

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

// memNet is an in-memory network. disconnecting a node drops every rpc
// to or from it, which is how a crash or partition looks to the others.
type memNet struct {
	mu    sync.Mutex
	nodes map[string]*Node
	down  map[string]bool
}

type memTransport struct {
	net  *memNet
	from string
}

var errUnreachable = errors.New("unreachable")

func (m *memNet) target(from, to string) (*Node, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.down[from] || m.down[to] || m.nodes[to] == nil {
		return nil, errUnreachable
	}
	return m.nodes[to], nil
}

func (t *memTransport) RequestVote(_ context.Context, peer string, req *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	n, err := t.net.target(t.from, peer)
	if err != nil {
		return nil, err
	}
	return n.HandleRequestVote(req), nil
}

func (t *memTransport) AppendEntries(_ context.Context, peer string, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	n, err := t.net.target(t.from, peer)
	if err != nil {
		return nil, err
	}
	return n.HandleAppendEntries(req), nil
}

func (t *memTransport) InstallSnapshot(_ context.Context, peer string, req *raftpb.InstallSnapshotRequest) (*raftpb.InstallSnapshotResponse, error) {
	n, err := t.net.target(t.from, peer)
	if err != nil {
		return nil, err
	}
	return n.HandleInstallSnapshot(req), nil
}

func (t *memTransport) ReadIndex(ctx context.Context, peer string, req *raftpb.ReadIndexRequest) (*raftpb.ReadIndexResponse, error) {
	n, err := t.net.target(t.from, peer)
	if err != nil {
		return nil, err
	}
	return n.HandleReadIndex(ctx, req), nil
}

type cluster struct {
	t     *testing.T
	net   *memNet
	nodes []*Node
}

func newCluster(t *testing.T, size int) *cluster {
	t.Helper()
	return newClusterWith(t, size, nil)
}

func newClusterWith(t *testing.T, size int, tweak func(*Config)) *cluster {
	t.Helper()
	return newClusterWrapped(t, size, tweak, nil)
}

// newClusterWrapped lets a test wrap every node's transport before it starts
func newClusterWrapped(t *testing.T, size int, tweak func(*Config), wrap func(Transport) Transport) *cluster {
	t.Helper()
	net := &memNet{nodes: map[string]*Node{}, down: map[string]bool{}}
	ids := make([]string, size)
	for i := range ids {
		ids[i] = fmt.Sprintf("n%d", i+1)
	}

	c := &cluster{t: t, net: net}
	for _, id := range ids {
		var peers []string
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		cfg := DefaultConfig(id, peers)
		if tweak != nil {
			tweak(&cfg)
		}
		var tr Transport = &memTransport{net: net, from: id}
		if wrap != nil {
			tr = wrap(tr)
		}
		n := NewNode(cfg, tr)
		net.nodes[id] = n
		c.nodes = append(c.nodes, n)
	}
	for _, n := range c.nodes {
		n.Start()
	}
	// registered after the storage cleanups, so it runs before them
	t.Cleanup(func() {
		for _, n := range c.nodes {
			n.Stop()
		}
	})
	return c
}

func (c *cluster) disconnect(id string) { c.setDown(id, true) }
func (c *cluster) reconnect(id string)  { c.setDown(id, false) }

func (c *cluster) setDown(id string, down bool) {
	c.net.mu.Lock()
	c.net.down[id] = down
	c.net.mu.Unlock()
}

func (c *cluster) isDown(id string) bool {
	c.net.mu.Lock()
	defer c.net.mu.Unlock()
	return c.net.down[id]
}

// checkOneLeader waits for a leader among connected nodes and fails if
// it ever sees two leaders in the same term.
func (c *cluster) checkOneLeader() Status {
	c.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)

		leaders := map[uint64][]string{}
		var newest Status
		for _, n := range c.nodes {
			s := n.Status()
			if c.isDown(s.ID) || s.State != Leader {
				continue
			}
			leaders[s.Term] = append(leaders[s.Term], s.ID)
			if s.Term >= newest.Term {
				newest = s
			}
		}
		for term, ids := range leaders {
			if len(ids) > 1 {
				c.t.Fatalf("term %d has %d leaders: %v", term, len(ids), ids)
			}
		}
		if newest.ID != "" {
			return newest
		}
	}
	c.t.Fatal("no leader elected")
	return Status{}
}

func (c *cluster) checkNoLeader() {
	c.t.Helper()
	for _, n := range c.nodes {
		s := n.Status()
		if !c.isDown(s.ID) && s.State == Leader {
			c.t.Fatalf("%s thinks it's leader in term %d, shouldn't have quorum", s.ID, s.Term)
		}
	}
}

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.checkOneLeader()

	// with heartbeats going, the term shouldn't keep climbing
	time.Sleep(time.Second)
	again := c.checkOneLeader()
	if again.Term != leader.Term {
		t.Fatalf("term moved from %d to %d with no failures", leader.Term, again.Term)
	}
	for _, n := range c.nodes {
		if s := n.Status(); s.Leader != leader.ID {
			t.Errorf("%s thinks leader is %q, want %q", s.ID, s.Leader, leader.ID)
		}
	}
}

func TestReElection(t *testing.T) {
	c := newCluster(t, 3)
	old := c.checkOneLeader()

	c.disconnect(old.ID)
	next := c.checkOneLeader()
	if next.ID == old.ID || next.Term <= old.Term {
		t.Fatalf("expected a new leader in a later term, got %+v (old %+v)", next, old)
	}

	// old leader comes back, sees the higher term and steps down
	c.reconnect(old.ID)
	time.Sleep(500 * time.Millisecond)
	c.checkOneLeader()

	// lose two of three, nobody can win
	l := c.checkOneLeader()
	c.disconnect(l.ID)
	for _, n := range c.nodes {
		if id := n.Status().ID; id != l.ID {
			c.disconnect(id)
			break
		}
	}
	time.Sleep(time.Second)
	c.checkNoLeader()
}

func TestFiveNodes(t *testing.T) {
	c := newCluster(t, 5)
	first := c.checkOneLeader()
	c.disconnect(first.ID)
	second := c.checkOneLeader()
	c.disconnect(second.ID)
	// 3 of 5 left, still a majority
	c.checkOneLeader()
}

func TestRequestVoteRules(t *testing.T) {
	n := NewNode(DefaultConfig("n1", []string{"n2", "n3"}), nil)
	n.currentTerm = 2
	n.log = []*raftpb.LogEntry{{Index: 1, Term: 1}, {Index: 2, Term: 2}}

	vote := func(term uint64, cand string, lastIdx, lastTerm uint64) bool {
		return n.HandleRequestVote(&raftpb.RequestVoteRequest{
			Term: term, CandidateId: cand, LastLogIndex: lastIdx, LastLogTerm: lastTerm,
		}).VoteGranted
	}

	if vote(1, "n2", 5, 5) {
		t.Error("granted vote for a stale term")
	}
	if vote(3, "n2", 1, 1) {
		t.Error("granted vote to a candidate with an older log")
	}
	if vote(3, "n2", 1, 2) {
		t.Error("granted vote to a shorter log with the same last term")
	}
	if !vote(3, "n2", 2, 2) {
		t.Error("should vote for an equally up to date log")
	}
	if !vote(3, "n2", 2, 2) {
		t.Error("asking again in the same term should still be yes")
	}
	if vote(3, "n3", 9, 3) {
		t.Error("voted twice in one term")
	}
	if !vote(4, "n3", 9, 3) {
		t.Error("new term, should be able to vote again")
	}
}

func voteFor(n *Node, term uint64, cand string) bool {
	return n.HandleRequestVote(&raftpb.RequestVoteRequest{Term: term, CandidateId: cand}).VoteGranted
}
