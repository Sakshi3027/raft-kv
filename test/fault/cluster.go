package fault

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/Sakshi3027/raft-kv/internal/kv"
	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/internal/server"
	"github.com/Sakshi3027/raft-kv/internal/storage"
	"github.com/Sakshi3027/raft-kv/internal/transport"
	"github.com/Sakshi3027/raft-kv/proto/kvpb"
)

// Cluster runs real nodes (raft + kv + grpc servers + on-disk storage) in
// this process, with a fault Network between them. addresses stay the same
// across Kill/Restart so clients and peers can reconnect.
type Cluster struct {
	t   testing.TB
	dir string
	Net *Network
	IDs []string

	raftAddrs   map[string]string
	clientAddrs map[string]string
	SnapEvery   uint64

	mu       sync.Mutex
	nodes    map[string]*node
	firstLis map[string]net.Listener

	// every (term, leader) pair we ever saw, to catch split brain
	leaders map[uint64]map[string]bool
	stopMon chan struct{}
	monDone chan struct{}
}

type node struct {
	raft    *raft.Node
	servers []*grpc.Server
	cancel  context.CancelFunc
	closers []func()
}

func NewCluster(t testing.TB, size int) *Cluster {
	t.Helper()
	c := &Cluster{
		t:           t,
		dir:         t.TempDir(),
		Net:         NewNetwork(),
		raftAddrs:   map[string]string{},
		clientAddrs: map[string]string{},
		SnapEvery:   50,
		nodes:       map[string]*node{},
		firstLis:    map[string]net.Listener{},
		leaders:     map[uint64]map[string]bool{},
		stopMon:     make(chan struct{}),
		monDone:     make(chan struct{}),
	}
	// keep the first listeners open and hand them to the nodes, closing and
	// re-opening lets something else grab the port in between
	for i := 1; i <= size; i++ {
		id := fmt.Sprintf("n%d", i)
		c.IDs = append(c.IDs, id)
		rl, kl := freeListener(t), freeListener(t)
		c.raftAddrs[id], c.clientAddrs[id] = rl.Addr().String(), kl.Addr().String()
		c.firstLis[c.raftAddrs[id]], c.firstLis[c.clientAddrs[id]] = rl, kl
	}
	for _, id := range c.IDs {
		c.start(id)
	}
	go c.monitor()
	t.Cleanup(c.Shutdown)
	return c
}

func freeListener(t testing.TB) net.Listener {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func (c *Cluster) start(id string) {
	c.t.Helper()
	var peerIDs []string
	peerAddrs := map[string]string{}
	for _, p := range c.IDs {
		if p != id {
			peerIDs = append(peerIDs, p)
			peerAddrs[p] = c.raftAddrs[p]
		}
	}

	rs, err := storage.Open(filepath.Join(c.dir, id, "raft"))
	if err != nil {
		c.t.Fatal(err)
	}
	store, err := kv.Open(filepath.Join(c.dir, id, "kv"))
	if err != nil {
		c.t.Fatal(err)
	}
	store.Reset()

	grpcTrans := transport.NewClient(peerAddrs)
	cfg := raft.DefaultConfig(id, peerIDs)
	cfg.Storage = rs
	rn := raft.NewNode(cfg, &Transport{Net: c.Net, From: id, Inner: grpcTrans})
	fsm := kv.NewFSM(store)
	fsm.EnableSnapshots(rn, c.SnapEvery)
	ctx, cancel := context.WithCancel(context.Background())
	fsmDone := make(chan struct{})
	go func() {
		fsm.Run(ctx, rn.ApplyCh())
		close(fsmDone)
	}()

	raftSrv, kvSrv := grpc.NewServer(), grpc.NewServer()
	transport.RegisterRaft(raftSrv, rn)
	kvpb.RegisterKVServer(kvSrv, server.New(rn, fsm, c.clientAddrs))
	for srv, addr := range map[*grpc.Server]string{raftSrv: c.raftAddrs[id], kvSrv: c.clientAddrs[id]} {
		l, err := c.listen(addr)
		if err != nil {
			c.t.Fatalf("%s: listen %s: %v", id, addr, err)
		}
		go srv.Serve(l)
	}
	if err := rn.Start(); err != nil {
		c.t.Fatal(err)
	}

	c.mu.Lock()
	c.nodes[id] = &node{
		raft:    rn,
		servers: []*grpc.Server{raftSrv, kvSrv},
		cancel:  func() { cancel(); <-fsmDone }, // don't close the store under the fsm
		closers: []func(){grpcTrans.Close, func() { store.Close() }, func() { rs.Close() }},
	}
	c.mu.Unlock()
}

func (c *Cluster) listen(addr string) (net.Listener, error) {
	c.mu.Lock()
	l, ok := c.firstLis[addr]
	delete(c.firstLis, addr)
	c.mu.Unlock()
	if ok {
		return l, nil
	}
	return listenRetry(addr)
}

// the port was just freed by Kill, give the OS a moment
func listenRetry(addr string) (net.Listener, error) {
	var err error
	for i := 0; i < 50; i++ {
		var l net.Listener
		if l, err = net.Listen("tcp", addr); err == nil {
			return l, nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil, err
}

// Kill crashes a node. whatever it had on disk survives.
func (c *Cluster) Kill(id string) {
	c.mu.Lock()
	n := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	if n == nil {
		return
	}
	for _, s := range n.servers {
		s.Stop()
	}
	n.raft.Stop()
	n.cancel()
	for _, f := range n.closers {
		f()
	}
}

// Restart brings a killed node back from its data dir
func (c *Cluster) Restart(id string) {
	c.mu.Lock()
	_, alive := c.nodes[id]
	c.mu.Unlock()
	if !alive {
		c.start(id)
	}
}

func (c *Cluster) Alive(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.nodes[id]
	return ok
}

func (c *Cluster) Status(id string) (raft.Status, bool) {
	c.mu.Lock()
	n, ok := c.nodes[id]
	c.mu.Unlock()
	if !ok {
		return raft.Status{}, false
	}
	return n.raft.Status(), true
}

// Leader waits for a live node that is leader and can reach a majority
func (c *Cluster) Leader(timeout time.Duration) (string, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var best raft.Status
		for _, id := range c.IDs {
			if s, ok := c.Status(id); ok && s.State == raft.Leader && s.Term > best.Term {
				best = s
			}
		}
		if best.ID != "" && c.reachable(best.ID) >= len(c.IDs)/2+1 {
			return best.ID, nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return "", fmt.Errorf("no leader within %v", timeout)
}

func (c *Cluster) reachable(id string) int {
	n := 1
	for _, p := range c.IDs {
		if p != id && c.Alive(p) && !c.Net.Blocked(id, p) && !c.Net.Blocked(p, id) {
			n++
		}
	}
	return n
}

func (c *Cluster) ClientAddrs() []string {
	var out []string
	for _, id := range c.IDs {
		out = append(out, c.clientAddrs[id])
	}
	return out
}

func (c *Cluster) ClientAddr(id string) string { return c.clientAddrs[id] }

// monitor samples every node's status and remembers who claimed to lead
// each term
func (c *Cluster) monitor() {
	defer close(c.monDone)
	t := time.NewTicker(2 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-c.stopMon:
			return
		case <-t.C:
		}
		for _, id := range c.IDs {
			s, ok := c.Status(id)
			if !ok || s.State != raft.Leader {
				continue
			}
			c.mu.Lock()
			if c.leaders[s.Term] == nil {
				c.leaders[s.Term] = map[string]bool{}
			}
			c.leaders[s.Term][s.ID] = true
			c.mu.Unlock()
		}
	}
}

// CheckOneLeaderPerTerm fails the test if two nodes ever led the same term
func (c *Cluster) CheckOneLeaderPerTerm() {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for term, ids := range c.leaders {
		if len(ids) > 1 {
			c.t.Fatalf("split brain: term %d had leaders %v", term, ids)
		}
	}
}

func (c *Cluster) Shutdown() {
	select {
	case <-c.stopMon:
	default:
		close(c.stopMon)
		<-c.monDone
	}
	for _, id := range c.IDs {
		c.Kill(id)
	}
}
