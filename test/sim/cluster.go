package sim

import (
	"context"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/Sakshi3027/raft-kv/internal/kv"
	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/internal/server"
	"github.com/Sakshi3027/raft-kv/internal/storage"
)

// Cluster is N nodes in memory. raft storage outlives a crash (that's the
// "disk"), the kv store doesn't, same as the real server which rebuilds it
// from snapshot + log on start.
type Cluster struct {
	IDs  []string
	Net  *Network
	seed uint64

	mu      sync.Mutex
	nodes   map[string]*simNode
	disks   map[string]*storage.Badger
	applied map[uint64]appliedEntry // index -> what got applied there, across all nodes
	leaders map[uint64]string       // term -> leader
	errs    []string
	restart map[string]int // how many times each node was restarted, for seeding
	voters  int            // how many of IDs start out in the config, the rest join later

	// read modes, picked by the seed
	Leases        bool
	FollowerReads bool
}

type appliedEntry struct {
	hash uint64
	node string
}

type simNode struct {
	raft   *raft.Node
	srv    *server.Server
	cancel context.CancelFunc
	done   chan struct{}
	store  *kv.Store
}

// NewCluster starts size voters plus spare nodes that start with -join
// and only become members if the nemesis adds them
func NewCluster(seed uint64, size, spares int, opts ...func(*Cluster)) (*Cluster, error) {
	c := &Cluster{
		Net:     NewNetwork(rand.New(rand.NewPCG(seed, 1))),
		seed:    seed,
		nodes:   map[string]*simNode{},
		disks:   map[string]*storage.Badger{},
		applied: map[uint64]appliedEntry{},
		leaders: map[uint64]string{},
		restart: map[string]int{},
		voters:  size,
	}
	for _, o := range opts {
		o(c)
	}
	for i := 1; i <= size+spares; i++ {
		id := fmt.Sprintf("n%d", i)
		c.IDs = append(c.IDs, id)
		d, err := storage.Open("")
		if err != nil {
			return nil, err
		}
		c.disks[id] = d
	}
	for _, id := range c.IDs {
		if err := c.start(id); err != nil {
			return nil, err
		}
	}
	return c, nil
}

func (c *Cluster) start(id string) error {
	var peers []string
	hints := map[string]string{}
	joiner := true
	for i, p := range c.IDs {
		hints[p] = p // "address" of a node is just its id here
		if i < c.voters {
			if p == id {
				joiner = false
			} else {
				peers = append(peers, p)
			}
		}
	}
	c.mu.Lock()
	c.restart[id]++
	gen := c.restart[id]
	c.mu.Unlock()

	cfg := raft.DefaultConfig(id, peers)
	cfg.Join = joiner
	cfg.ElectionTimeoutMin, cfg.ElectionTimeoutMax = 40*time.Millisecond, 80*time.Millisecond
	cfg.HeartbeatInterval = 10 * time.Millisecond
	cfg.MaxBatch = 64
	cfg.LeaseReads = c.Leases
	cfg.Storage = c.disks[id]
	cfg.Rand = rand.New(rand.NewPCG(c.seed, uint64(len(id)*1000+int(id[1])*10+gen)))

	store, err := kv.Open("")
	if err != nil {
		return err
	}
	node := raft.NewNode(cfg, transport{net: c.Net, from: id})
	fsm := kv.NewFSM(store)
	fsm.EnableSnapshots(node, 20)

	// sit between raft and the fsm so we can check every applied entry
	ctx, cancel := context.WithCancel(context.Background())
	feed := make(chan raft.ApplyMsg)
	done := make(chan struct{})
	go func() {
		defer close(done)
		fsmDone := make(chan struct{})
		go func() { fsm.Run(ctx, feed); close(fsmDone) }()
		defer func() { <-fsmDone }()
		for {
			select {
			case <-ctx.Done():
				return
			case m := <-node.ApplyCh():
				if m.Snapshot == nil {
					c.recordApplied(id, m)
				}
				select {
				case feed <- m:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	if err := node.Start(); err != nil {
		cancel()
		return err
	}
	c.mu.Lock()
	c.nodes[id] = &simNode{raft: node, srv: server.New(node, fsm, hints), cancel: cancel, done: done, store: store}
	c.mu.Unlock()
	c.Net.set(id, node)
	return nil
}

// recordApplied checks state machine safety: no two nodes ever apply
// different commands at the same index
func (c *Cluster) recordApplied(id string, m raft.ApplyMsg) {
	h := fnv.New64a()
	fmt.Fprintf(h, "%d/", m.Term)
	h.Write(m.Command)
	sum := h.Sum64()
	c.mu.Lock()
	defer c.mu.Unlock()
	if prev, ok := c.applied[m.Index]; ok && prev.hash != sum {
		c.errs = append(c.errs, fmt.Sprintf("index %d: %s and %s applied different entries", m.Index, prev.node, id))
		return
	}
	c.applied[m.Index] = appliedEntry{hash: sum, node: id}
}

func (c *Cluster) Crash(id string) {
	c.mu.Lock()
	n := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	if n == nil {
		return
	}
	c.Net.set(id, nil)
	n.raft.Stop()
	n.cancel()
	<-n.done
	n.store.Close()
}

func (c *Cluster) Restart(id string) error {
	if c.Alive(id) {
		return nil
	}
	return c.start(id)
}

func (c *Cluster) Alive(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id] != nil
}

func (c *Cluster) server(id string) *server.Server {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n := c.nodes[id]; n != nil {
		return n.srv
	}
	return nil
}

// watch samples statuses for election safety: one leader per term, ever
func (c *Cluster) watch(ctx context.Context) {
	t := time.NewTicker(time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		c.mu.Lock()
		for id, n := range c.nodes {
			s := n.raft.Status()
			if s.State != raft.Leader {
				continue
			}
			if prev, ok := c.leaders[s.Term]; ok && prev != id {
				c.errs = append(c.errs, fmt.Sprintf("term %d has two leaders: %s and %s", s.Term, prev, id))
			}
			c.leaders[s.Term] = id
		}
		c.mu.Unlock()
	}
}

func (c *Cluster) Errors() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.errs...)
}

func (c *Cluster) Close() {
	for _, id := range c.IDs {
		c.Crash(id)
	}
	for _, d := range c.disks {
		d.Close()
	}
}

func (c *Cluster) describe() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := ""
	for _, id := range c.IDs {
		if n := c.nodes[id]; n != nil {
			s := n.raft.Status()
			out += fmt.Sprintf("%s=%s/t%d/c%d/l%d/s%d ", id, s.State, s.Term, s.CommitIndex, s.LastIndex, s.SnapIndex)
		} else {
			out += id + "=down "
		}
	}
	return out
}

// leader returns a live node that thinks it's leader, if any
func (c *Cluster) leader() *raft.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, n := range c.nodes {
		if n.raft.Status().State == raft.Leader {
			return n.raft
		}
	}
	return nil
}
