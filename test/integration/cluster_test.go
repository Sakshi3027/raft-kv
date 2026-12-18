// Package integration runs real nodes over grpc on localhost.
package integration

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/Sakshi3027/raft-kv/client"
	"github.com/Sakshi3027/raft-kv/internal/kv"
	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/internal/server"
	"github.com/Sakshi3027/raft-kv/internal/transport"
	"github.com/Sakshi3027/raft-kv/proto/kvpb"
)

type testNode struct {
	id      string
	node    *raft.Node
	raftSrv *grpc.Server
	kvSrv   *grpc.Server
	cancel  context.CancelFunc
	stopped bool
}

func (n *testNode) kill() {
	if n.stopped {
		return
	}
	n.stopped = true
	n.kvSrv.Stop()
	n.raftSrv.Stop()
	n.node.Stop()
	n.cancel()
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
	ids := make([]string, size)
	raftLis := map[string]net.Listener{}
	kvLis := map[string]net.Listener{}
	raftAddrs := map[string]string{}
	clientAddrs := map[string]string{}
	var addrs []string
	for i := range ids {
		id := fmt.Sprintf("n%d", i+1)
		ids[i] = id
		raftLis[id], kvLis[id] = listen(t), listen(t)
		raftAddrs[id] = raftLis[id].Addr().String()
		clientAddrs[id] = kvLis[id].Addr().String()
		addrs = append(addrs, clientAddrs[id])
	}

	var nodes []*testNode
	for _, id := range ids {
		peers := map[string]string{}
		var peerIDs []string
		for _, p := range ids {
			if p != id {
				peers[p] = raftAddrs[p]
				peerIDs = append(peerIDs, p)
			}
		}
		store, err := kv.Open("")
		if err != nil {
			t.Fatal(err)
		}
		trans := transport.NewClient(peers)
		node := raft.NewNode(raft.DefaultConfig(id, peerIDs), trans)
		fsm := kv.NewFSM(store)
		ctx, cancel := context.WithCancel(context.Background())
		go fsm.Run(ctx, node.ApplyCh())

		raftSrv, kvSrv := grpc.NewServer(), grpc.NewServer()
		transport.RegisterRaft(raftSrv, node)
		kvpb.RegisterKVServer(kvSrv, server.New(node, fsm, clientAddrs))
		go raftSrv.Serve(raftLis[id])
		go kvSrv.Serve(kvLis[id])

		tn := &testNode{id: id, node: node, raftSrv: raftSrv, kvSrv: kvSrv, cancel: cancel}
		nodes = append(nodes, tn)
		t.Cleanup(func() { tn.kill(); trans.Close(); store.Close() })
	}
	for _, n := range nodes {
		n.node.Start()
	}
	return nodes, addrs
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
