package raft

import (
	"fmt"
	"testing"
	"time"

	"github.com/Sakshi3027/raft-kv/internal/storage"
)

// newDurableCluster is newCluster but every node has on-disk storage
func newDurableCluster(t *testing.T, size int) (*cluster, map[string]*storage.Badger) {
	t.Helper()
	stores := map[string]*storage.Badger{}
	for i := 1; i <= size; i++ {
		s, err := storage.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		stores[fmt.Sprintf("n%d", i)] = s
		t.Cleanup(func() { s.Close() })
	}
	c := newClusterWith(t, size, func(cfg *Config) { cfg.Storage = stores[cfg.ID] })
	return c, stores
}

// restart throws away the in-memory node and builds a new one from disk
func (c *cluster) restart(id string) {
	c.t.Helper()
	old := c.node(id)
	old.Stop()
	n := NewNode(old.cfg, &memTransport{net: c.net, from: id})
	c.net.mu.Lock()
	c.net.nodes[id] = n
	c.net.mu.Unlock()
	for i := range c.nodes {
		if c.nodes[i] == old {
			c.nodes[i] = n
		}
	}
	if err := n.Start(); err != nil {
		c.t.Fatal(err)
	}
}

func TestRestartKeepsTermVoteAndLog(t *testing.T) {
	c, _ := newDurableCluster(t, 3)
	var last uint64
	for i := 0; i < 10; i++ {
		last = c.propose(fmt.Sprintf("v%d", i))
	}
	c.waitCommitted(last, 3)

	before := map[string]Status{}
	for _, id := range allIDs(c) {
		before[id] = c.node(id).Status()
	}
	for _, id := range allIDs(c) {
		c.restart(id)
	}
	for _, id := range allIDs(c) {
		s := c.node(id).Status()
		if s.Term < before[id].Term || s.LastIndex < before[id].LastIndex {
			t.Fatalf("%s came back with term %d last %d, had %d %d",
				id, s.Term, s.LastIndex, before[id].Term, before[id].LastIndex)
		}
	}

	next := c.propose("after-restart")
	c.waitCommitted(next, 3)
	c.checkLogsMatch(allIDs(c)...)
}

// a node that voted, crashed and came back must not vote again in that term
func TestVoteSurvivesCrash(t *testing.T) {
	s, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	cfg := DefaultConfig("n1", []string{"n2", "n3"})
	cfg.Storage = s
	cfg.ElectionTimeoutMin, cfg.ElectionTimeoutMax = time.Hour, time.Hour // don't start elections

	n := NewNode(cfg, nil)
	n.Start()
	if !voteFor(n, 4, "n2") {
		t.Fatal("first vote should be granted")
	}
	n.Stop()

	n = NewNode(cfg, nil)
	n.Start()
	defer n.Stop()
	if voteFor(n, 4, "n3") {
		t.Fatal("voted twice in term 4 after a restart")
	}
}
