package raft

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"
)

func (c *cluster) node(id string) *Node {
	for _, n := range c.nodes {
		if n.cfg.ID == id {
			return n
		}
	}
	c.t.Fatalf("no node %s", id)
	return nil
}

func (n *Node) logCopy() [][]byte {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([][]byte, len(n.log))
	for i, e := range n.log {
		out[i] = e.Command
	}
	return out
}

// propose on the current leader, retrying if leadership moves
func (c *cluster) propose(cmd string) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		l := c.checkOneLeader()
		if idx, _, ok := c.node(l.ID).Propose([]byte(cmd)); ok {
			return idx
		}
	}
	c.t.Fatalf("couldn't propose %q", cmd)
	return 0
}

// waitCommitted waits until want nodes (connected or not) have committed idx
func (c *cluster) waitCommitted(idx uint64, want int) {
	c.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		got := 0
		for _, n := range c.nodes {
			if n.Status().CommitIndex >= idx {
				got++
			}
		}
		if got >= want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("index %d not committed on %d nodes", idx, want)
}

// checkLogsMatch makes sure every node agrees on all committed entries
func (c *cluster) checkLogsMatch(ids ...string) {
	c.t.Helper()
	ref := c.node(ids[0]).logCopy()
	for _, id := range ids[1:] {
		got := c.node(id).logCopy()
		if len(got) != len(ref) {
			c.t.Fatalf("%s has %d entries, %s has %d", id, len(got), ids[0], len(ref))
		}
		for i := range ref {
			if !bytes.Equal(got[i], ref[i]) {
				c.t.Fatalf("entry %d differs: %s=%q %s=%q", i+1, ids[0], ref[i], id, got[i])
			}
		}
	}
}

func allIDs(c *cluster) []string {
	var ids []string
	for _, n := range c.nodes {
		ids = append(ids, n.cfg.ID)
	}
	return ids
}

func TestBasicAgree(t *testing.T) {
	c := newCluster(t, 3)
	var last uint64
	for i := 0; i < 5; i++ {
		last = c.propose(fmt.Sprintf("cmd-%d", i))
	}
	c.waitCommitted(last, 3)
	c.checkLogsMatch(allIDs(c)...)
}

func TestFollowerCatchesUp(t *testing.T) {
	c := newCluster(t, 3)
	l := c.checkOneLeader()

	var lagger string
	for _, id := range allIDs(c) {
		if id != l.ID {
			lagger = id
			break
		}
	}
	c.disconnect(lagger)

	var last uint64
	for i := 0; i < 20; i++ {
		last = c.propose(fmt.Sprintf("x%d", i))
	}
	c.waitCommitted(last, 2) // leader + the other follower is enough

	c.reconnect(lagger)
	c.waitCommitted(last, 3)
	c.checkLogsMatch(allIDs(c)...)
}

func TestNoCommitWithoutMajority(t *testing.T) {
	c := newCluster(t, 3)
	first := c.propose("before")
	c.waitCommitted(first, 3)

	l := c.checkOneLeader()
	for _, id := range allIDs(c) {
		if id != l.ID {
			c.disconnect(id)
		}
	}
	idx, _, ok := c.node(l.ID).Propose([]byte("alone"))
	if !ok {
		t.Fatal("leader refused proposal")
	}
	time.Sleep(500 * time.Millisecond)
	if got := c.node(l.ID).Status().CommitIndex; got >= idx {
		t.Fatalf("leader committed index %d without a majority", got)
	}

	for _, id := range allIDs(c) {
		c.reconnect(id)
	}
	last := c.propose("after")
	c.waitCommitted(last, 3)
	c.checkLogsMatch(allIDs(c)...)
}

// leader gets cut off with a bunch of uncommitted entries, the rest of the
// cluster moves on, and when it comes back its extra entries get replaced.
// with 50 bad entries this also exercises fast backtracking.
func TestStaleLeaderEntriesOverwritten(t *testing.T) {
	c := newCluster(t, 5)
	base := c.propose("base")
	c.waitCommitted(base, 5)

	old := c.checkOneLeader()
	c.disconnect(old.ID)
	for i := 0; i < 50; i++ {
		c.node(old.ID).Propose([]byte(fmt.Sprintf("lost-%d", i)))
	}

	var last uint64
	for i := 0; i < 10; i++ {
		last = c.propose(fmt.Sprintf("kept-%d", i))
	}
	c.waitCommitted(last, 4)

	c.reconnect(old.ID)
	c.waitCommitted(last, 5)
	c.checkLogsMatch(allIDs(c)...)

	for _, cmd := range c.node(old.ID).logCopy() {
		if bytes.HasPrefix(cmd, []byte("lost-")) {
			t.Fatalf("old leader still has %q", cmd)
		}
	}
}

func TestReadIndex(t *testing.T) {
	c := newCluster(t, 3)
	idx := c.propose("x")
	c.waitCommitted(idx, 3)

	l := c.checkOneLeader()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ri, err := c.node(l.ID).ReadIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if ri < idx {
		t.Fatalf("read index %d is behind committed write %d", ri, idx)
	}

	for _, id := range allIDs(c) {
		if id != l.ID {
			if _, err := c.node(id).ReadIndex(ctx); err != ErrNotLeader {
				t.Fatalf("follower %s: got %v, want ErrNotLeader", id, err)
			}
		}
	}

	// cut the leader off, it still thinks it's leader but must not serve reads
	for _, id := range allIDs(c) {
		if id != l.ID {
			c.disconnect(id)
		}
	}
	short, cancel2 := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel2()
	if _, err := c.node(l.ID).ReadIndex(short); err == nil {
		t.Fatal("isolated leader served a read")
	}
}
