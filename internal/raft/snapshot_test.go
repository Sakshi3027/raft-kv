package raft

import (
	"fmt"
	"testing"
	"time"
)

// snapshotWhenApplied keeps calling Snapshot until the node has applied idx
func snapshotWhenApplied(t *testing.T, n *Node, idx uint64) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		n.Snapshot(idx, []byte(fmt.Sprintf("state@%d", idx)))
		if n.Status().SnapIndex >= idx {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("%s never snapshotted %d", n.cfg.ID, idx)
}

func TestLaggingFollowerGetsSnapshot(t *testing.T) {
	c, _ := newDurableCluster(t, 3)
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
	for i := 0; i < 50; i++ {
		last = c.propose(fmt.Sprintf("v%d", i))
	}
	c.waitCommitted(last, 2)

	// everyone still connected compacts, so the log the lagger needs is gone
	for _, id := range allIDs(c) {
		if id != lagger {
			snapshotWhenApplied(t, c.node(id), last)
		}
	}

	c.reconnect(lagger)
	c.waitCommitted(last, 3)

	ln := c.node(lagger)
	if s := ln.Status(); s.SnapIndex < last {
		t.Fatalf("lagger snap index %d, expected a snapshot at %d", s.SnapIndex, last)
	}

	// and the state machine got told to load it
	deadline := time.After(3 * time.Second)
	for {
		select {
		case m := <-ln.ApplyCh():
			if m.Snapshot != nil {
				if string(m.Snapshot) != fmt.Sprintf("state@%d", last) {
					t.Fatalf("wrong snapshot %q", m.Snapshot)
				}
				return
			}
		case <-deadline:
			t.Fatal("snapshot never reached the apply channel")
		}
	}
}

func TestSnapshotSurvivesRestart(t *testing.T) {
	c, _ := newDurableCluster(t, 3)
	var last uint64
	for i := 0; i < 20; i++ {
		last = c.propose(fmt.Sprintf("v%d", i))
	}
	c.waitCommitted(last, 3)
	id := allIDs(c)[0]
	snapshotWhenApplied(t, c.node(id), last)

	c.restart(id)
	n := c.node(id)
	if s := n.Status(); s.SnapIndex != last || s.CommitIndex < last {
		t.Fatalf("after restart snap=%d commit=%d, want %d", s.SnapIndex, s.CommitIndex, last)
	}
	select {
	case m := <-n.ApplyCh():
		if m.Snapshot == nil || m.Index != last {
			t.Fatalf("first thing on applyCh after restart should be the snapshot, got index %d", m.Index)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("snapshot not redelivered after restart")
	}

	next := c.propose("after")
	c.waitCommitted(next, 3)
}
