package raft

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

// addJoiner starts a node that knows nothing and waits to be added
func (c *cluster) addJoiner(id string) *Node {
	c.t.Helper()
	cfg := DefaultConfig(id, nil)
	cfg.Join = true
	n := NewNode(cfg, &memTransport{net: c.net, from: id})
	c.net.mu.Lock()
	c.net.nodes[id] = n
	c.net.mu.Unlock()
	c.nodes = append(c.nodes, n)
	if err := n.Start(); err != nil {
		c.t.Fatal(err)
	}
	return n
}

func (c *cluster) leaderNode() *Node {
	c.t.Helper()
	return c.node(c.checkOneLeader().ID)
}

// changeMembers retries while the leader is busy or moving, like an admin would
func (c *cluster) change(f func(n *Node, ctx context.Context) error) {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := f(c.leaderNode(), ctx)
		cancel()
		if err == nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("membership change never went through")
}

func memberIDs(n *Node) []string {
	var ids []string
	for _, m := range n.Members() {
		ids = append(ids, m.Id)
	}
	return ids
}

func TestAddMember(t *testing.T) {
	c := newCluster(t, 3)
	var last uint64
	for i := 0; i < 10; i++ {
		last = c.propose(fmt.Sprintf("before-%d", i))
	}
	c.waitCommitted(last, 3)

	n4 := c.addJoiner("n4")
	time.Sleep(300 * time.Millisecond)
	if s := n4.Status(); s.Term != 0 || s.State != Follower {
		t.Fatalf("joiner campaigned before being added: %+v", s)
	}

	c.change(func(l *Node, ctx context.Context) error { return l.AddMember(ctx, &raftpb.Member{Id: "n4"}) })
	c.waitCommitted(last, 4) // n4 caught up on the old entries too
	if got := memberIDs(n4); len(got) != 4 {
		t.Fatalf("n4 sees members %v", got)
	}

	// 4 nodes need 3 for a majority. cut one old follower off: the leader,
	// the other old follower and n4 still make 3, so n4 is really voting.
	l := c.checkOneLeader()
	for _, id := range []string{"n1", "n2", "n3"} {
		if id != l.ID {
			c.disconnect(id)
			break
		}
	}
	next := c.propose("after-add")
	c.waitCommitted(next, 3)
}

func TestRemoveMember(t *testing.T) {
	c := newCluster(t, 5)
	l := c.checkOneLeader()
	var gone []string
	for _, id := range allIDs(c) {
		if id != l.ID && len(gone) < 2 {
			gone = append(gone, id)
		}
	}
	for _, id := range gone {
		id := id
		c.change(func(l *Node, ctx context.Context) error { return l.RemoveMember(ctx, id) })
	}
	if got := memberIDs(c.leaderNode()); len(got) != 3 {
		t.Fatalf("members after removing 2: %v", got)
	}
	for _, id := range gone {
		c.disconnect(id)
	}
	// 3 left, majority is 2: lose one more and it still works
	for _, id := range allIDs(c) {
		if id != c.checkOneLeader().ID && !contains(gone, id) {
			c.disconnect(id)
			break
		}
	}
	idx := c.propose("after-remove")
	c.waitCommitted(idx, 2)

	// the removed nodes never get back in by starting elections
	for _, id := range gone {
		c.reconnect(id)
	}
	before := c.checkOneLeader()
	time.Sleep(500 * time.Millisecond)
	if after := c.checkOneLeader(); after.Term != before.Term {
		t.Fatalf("removed nodes disrupted the cluster: term %d -> %d", before.Term, after.Term)
	}
}

// a joining node given addresses (like cmd/server passes them) still has
// to wait, it must never decide it's a one node cluster on its own
func TestJoinerWithMembersWaits(t *testing.T) {
	cfg := DefaultConfig("n9", nil)
	cfg.Join = true
	cfg.Members = []*raftpb.Member{{Id: "n9", RaftAddr: "localhost:7009"}}
	cfg.ElectionTimeoutMin, cfg.ElectionTimeoutMax = 20*time.Millisecond, 40*time.Millisecond
	n := NewNode(cfg, nil)
	n.Start()
	defer n.Stop()
	time.Sleep(300 * time.Millisecond)
	if s := n.Status(); s.State != Follower || s.Term != 0 {
		t.Fatalf("joiner elected itself: %+v", s)
	}
}

func TestOneChangeAtATime(t *testing.T) {
	c := newCluster(t, 3)
	l := c.leaderNode()
	time.Sleep(100 * time.Millisecond) // let the no-op commit
	for _, id := range allIDs(c) {
		if id != l.cfg.ID {
			c.disconnect(id) // nothing can commit now
		}
	}
	go l.AddMember(context.Background(), &raftpb.Member{Id: "n4"})
	time.Sleep(50 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := l.AddMember(ctx, &raftpb.Member{Id: "n5"}); !errors.Is(err, ErrChangeInProgress) {
		t.Fatalf("second change while the first is pending: got %v", err)
	}
}

func TestLeaderRemovesItself(t *testing.T) {
	c := newCluster(t, 3)
	old := c.checkOneLeader()
	c.change(func(l *Node, ctx context.Context) error { return l.RemoveMember(ctx, old.ID) })
	c.disconnect(old.ID) // gone for good, like an operator would shut it down

	next := c.checkOneLeader()
	if next.ID == old.ID {
		t.Fatal("removed leader still leading")
	}
	idx := c.propose("without-the-old-leader")
	c.waitCommitted(idx, 2)
}

func contains(xs []string, x string) bool {
	for _, y := range xs {
		if y == x {
			return true
		}
	}
	return false
}
