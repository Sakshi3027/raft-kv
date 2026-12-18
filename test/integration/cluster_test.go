// Package integration runs real nodes over grpc on localhost.
package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Sakshi3027/raft-kv/client"
	"github.com/Sakshi3027/raft-kv/internal/kv"
	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/internal/server"
	"github.com/Sakshi3027/raft-kv/internal/shard"
	"github.com/Sakshi3027/raft-kv/internal/storage"
	"github.com/Sakshi3027/raft-kv/internal/transport"
	"github.com/Sakshi3027/raft-kv/proto/kvpb"
	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

type testNode struct {
	id      string
	node    *raft.Node   // group 0
	groups  []*raft.Node // every group, same as node when there's one
	raftSrv *grpc.Server
	kvSrv   *grpc.Server
	cancel  context.CancelFunc
	closers []func()
	stopped bool
}

// kill stops the node and releases its files, like a process exiting
func (n *testNode) kill() {
	if n.stopped {
		return
	}
	n.stopped = true
	n.kvSrv.Stop()
	n.raftSrv.Stop()
	for _, g := range n.groups {
		if g != nil {
			g.Stop()
		}
	}
	n.cancel()
	for _, c := range n.closers {
		c()
	}
}

// listenOn grabs a port a killed node just let go of
func listenOn(t *testing.T, addr string) net.Listener {
	t.Helper()
	var err error
	for i := 0; i < 50; i++ {
		var l net.Listener
		if l, err = net.Listen("tcp", addr); err == nil {
			return l
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal(err)
	return nil
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func startCluster(t *testing.T, size int) ([]*testNode, []string) {
	t.Helper()
	return startClusterIn(t, size, "")
}

// startClusterIn keeps each node's data under dir/<id>, "" = in memory
func startClusterIn(t *testing.T, size int, dir string) ([]*testNode, []string) {
	t.Helper()
	return startSharded(t, size, dir, 1, 0)
}

// startSharded runs shards raft groups on every node, like -shards
// replicas > 0 places each group on that many nodes, like -replicas
func startSharded(t *testing.T, size int, dir string, shards, replicas int) ([]*testNode, []string) {
	t.Helper()
	ids := make([]string, size)
	raftLis := map[string]net.Listener{}
	kvLis := map[string]net.Listener{}
	raftAddrs := map[string]string{}
	clientAddrs := map[string]string{}
	var addrs []string
	// with a data dir, a second start reuses the same addresses, like a real
	// restart. they're part of the replicated config, see docs/design.md.
	saved := map[string][2]string{}
	addrFile := filepath.Join(dir, "addrs.json")
	if dir != "" {
		if b, err := os.ReadFile(addrFile); err == nil {
			json.Unmarshal(b, &saved)
		}
	}
	for i := range ids {
		id := fmt.Sprintf("n%d", i+1)
		ids[i] = id
		if a, ok := saved[id]; ok {
			raftLis[id], kvLis[id] = listenOn(t, a[0]), listenOn(t, a[1])
		} else {
			raftLis[id], kvLis[id] = listen(t), listen(t)
		}
		raftAddrs[id] = raftLis[id].Addr().String()
		clientAddrs[id] = kvLis[id].Addr().String()
		saved[id] = [2]string{raftAddrs[id], clientAddrs[id]}
		addrs = append(addrs, clientAddrs[id])
	}
	if dir != "" {
		b, _ := json.Marshal(saved)
		os.WriteFile(addrFile, b, 0o644)
	}

	var nodes []*testNode
	for _, id := range ids {
		nodes = append(nodes, startGroups(t, id, ids, raftAddrs, clientAddrs, raftLis[id], kvLis[id], dir, false, shards, replicas))
	}
	for _, n := range nodes {
		for _, g := range n.groups {
			if g != nil {
				g.Start()
			}
		}
	}
	return nodes, addrs
}

// startNode wires up one node the same way cmd/server does. join=true
// starts it empty, waiting to be added.
func startNode(t *testing.T, id string, ids []string, raftAddrs, clientAddrs map[string]string,
	raftL, kvL net.Listener, dir string, join bool) *testNode {
	t.Helper()
	return startGroups(t, id, ids, raftAddrs, clientAddrs, raftL, kvL, dir, join, 1, 0)
}

func startGroups(t *testing.T, id string, ids []string, raftAddrs, clientAddrs map[string]string,
	raftL, kvL net.Listener, dir string, join bool, shards, replicas int) *testNode {
	t.Helper()
	peers := map[string]string{}
	var peerIDs []string
	members := []*raftpb.Member{{Id: id, RaftAddr: raftAddrs[id], ClientAddr: clientAddrs[id]}}
	for _, p := range ids {
		if p != id {
			peers[p] = raftAddrs[p]
			peerIDs = append(peerIDs, p)
			members = append(members, &raftpb.Member{Id: p, RaftAddr: raftAddrs[p], ClientAddr: clientAddrs[p]})
		}
	}
	trans := transport.NewClient(peers)
	var srv *server.Server
	var groups []server.Group
	var nodes []*raft.Node
	var cancels []func()
	closers := []func(){trans.Close}
	for g := 0; g < shards; g++ {
		owners := shard.Place(ids, g, replicas)
		if !slices.Contains(owners, id) {
			nodes = append(nodes, nil)
			groups = append(groups, server.Group{Owners: owners})
			continue
		}
		var gPeers []string
		var gMembers []*raftpb.Member
		for _, m := range members {
			if slices.Contains(owners, m.Id) {
				gMembers = append(gMembers, m)
				if m.Id != id {
					gPeers = append(gPeers, m.Id)
				}
			}
		}
		raftDir, kvDir := "", ""
		if dir != "" {
			sub := filepath.Join(dir, id)
			if shards > 1 {
				sub = filepath.Join(sub, fmt.Sprintf("group-%d", g))
			}
			raftDir, kvDir = filepath.Join(sub, "raft"), filepath.Join(sub, "kv")
		}
		rs, err := storage.Open(raftDir)
		if err != nil {
			t.Fatal(err)
		}
		store, err := kv.Open(kvDir)
		if err != nil {
			t.Fatal(err)
		}
		store.Reset() // same as cmd/server, rebuilt from snapshot + log
		cfg := raft.DefaultConfig(id, gPeers)
		cfg.Group = uint32(g)
		cfg.Storage = rs
		cfg.Members = gMembers
		cfg.Join = join
		cfg.OnMembership = func(ms []*raftpb.Member) {
			trans.SetGroupPeers(uint32(g), ms, id)
			if srv != nil {
				srv.SetMembers(ms)
			}
		}
		node := raft.NewNode(cfg, trans)
		fsm := kv.NewFSM(store)
		fsm.EnableSnapshots(node, 10)
		ctx, stopFSM := context.WithCancel(context.Background())
		fsmDone := make(chan struct{})
		go func() {
			fsm.Run(ctx, node.ApplyCh())
			close(fsmDone)
		}()
		cancels = append(cancels, func() { stopFSM(); <-fsmDone })
		closers = append(closers, func() { store.Close() }, func() { rs.Close() })
		nodes = append(nodes, node)
		groups = append(groups, server.Group{Node: node, FSM: fsm})
	}

	raftSrv, kvSrv := transport.NewServer(nodes...), grpc.NewServer()
	srv = server.NewSharded(groups, clientAddrs)
	kvpb.RegisterKVServer(kvSrv, srv)
	go raftSrv.Serve(raftL)
	go kvSrv.Serve(kvL)

	cancel := func() {
		for _, c := range cancels {
			c()
		}
	}
	tn := &testNode{id: id, node: nodes[0], groups: nodes, raftSrv: raftSrv, kvSrv: kvSrv, cancel: cancel, closers: closers}
	t.Cleanup(tn.kill)
	return tn
}

func leader(t *testing.T, nodes []*testNode) *testNode {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range nodes {
			if !n.stopped && n.node.Status().State == raft.Leader {
				return n
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no leader")
	return nil
}

func TestPutGetThroughAnyNode(t *testing.T) {
	_, addrs := startCluster(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// each client only knows one node, followers have to redirect it
	for i, addr := range addrs {
		c := client.New([]string{addr})
		defer c.Close()
		key := fmt.Sprintf("k%d", i)
		if err := c.Put(ctx, key, []byte(addr)); err != nil {
			t.Fatalf("put via %s: %v", addr, err)
		}
	}
	c := client.New(addrs)
	defer c.Close()
	for i, addr := range addrs {
		v, found, err := c.Get(ctx, fmt.Sprintf("k%d", i))
		if err != nil || !found || string(v) != addr {
			t.Fatalf("get k%d = %q %v %v", i, v, found, err)
		}
	}
	if err := c.Delete(ctx, "k0"); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := c.Get(ctx, "k0"); found {
		t.Fatal("k0 still there after delete")
	}
}

func TestSurvivesLeaderCrash(t *testing.T) {
	nodes, addrs := startCluster(t, 3)
	c := client.New(addrs)
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	for i := 0; i < 20; i++ {
		if err := c.Put(ctx, fmt.Sprintf("before-%d", i), []byte("x")); err != nil {
			t.Fatal(err)
		}
	}

	old := leader(t, nodes)
	old.kill()
	start := time.Now()
	if err := c.Put(ctx, "after", []byte("y")); err != nil {
		t.Fatalf("write after leader crash: %v", err)
	}
	t.Logf("first write after crash took %v", time.Since(start).Round(time.Millisecond))

	newLeader := leader(t, nodes)
	if newLeader.id == old.id {
		t.Fatal("dead node still leader")
	}
	for i := 0; i < 20; i++ {
		if _, found, err := c.Get(ctx, fmt.Sprintf("before-%d", i)); err != nil || !found {
			t.Fatalf("lost acked write before-%d (err %v)", i, err)
		}
	}
	if v, _, _ := c.Get(ctx, "after"); string(v) != "y" {
		t.Fatalf("after = %q", v)
	}
}

// every node goes down, everything comes back from disk
func TestFullRestartKeepsData(t *testing.T) {
	dir := t.TempDir()
	nodes, addrs := startClusterIn(t, 3, dir)
	c := client.New(addrs)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	for i := 0; i < 35; i++ { // enough to snapshot a few times
		if err := c.Put(ctx, fmt.Sprintf("k%d", i), []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Delete(ctx, "k7"); err != nil {
		t.Fatal(err)
	}
	c.Close()
	for _, n := range nodes {
		n.kill()
	}

	_, addrs = startClusterIn(t, 3, dir)
	c = client.New(addrs)
	defer c.Close()
	for i := 0; i < 35; i++ {
		v, found, err := c.Get(ctx, fmt.Sprintf("k%d", i))
		if err != nil {
			t.Fatal(err)
		}
		if i == 7 {
			if found {
				t.Fatal("deleted key came back after restart")
			}
			continue
		}
		if !found || string(v) != fmt.Sprint(i) {
			t.Fatalf("k%d = %q (found %v) after restart", i, v, found)
		}
	}
}

// an empty key used to get into the log and stop every node that applied it
func TestBadKeyIsRejected(t *testing.T) {
	_, addrs := startCluster(t, 3)
	c := client.New(addrs)
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	err := c.Put(ctx, "", []byte("x"))
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("put with an empty key: got %v, want InvalidArgument", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("client kept retrying a request no node will take (%v)", time.Since(start))
	}
	if err := c.Put(ctx, strings.Repeat("k", kv.MaxKeySize+1), []byte("x")); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("oversized key: got %v", err)
	}
	// and the cluster is fine afterwards
	if err := c.Put(ctx, "ok", []byte("1")); err != nil {
		t.Fatal(err)
	}
}
