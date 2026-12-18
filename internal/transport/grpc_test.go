package transport

import (
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/Sakshi3027/raft-kv/internal/raft"
)

// three raft nodes talking over real tcp on localhost
func TestElectionOverGRPC(t *testing.T) {
	ids := []string{"n1", "n2", "n3"}
	addrs := map[string]string{}
	lis := map[string]net.Listener{}
	for _, id := range ids {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lis[id] = l
		addrs[id] = l.Addr().String()
	}

	var nodes []*raft.Node
	for _, id := range ids {
		var peers []string
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		cl := NewClient(addrs)
		node := raft.NewNode(raft.DefaultConfig(id, peers), cl)
		srv := grpc.NewServer()
		RegisterRaft(srv, node)
		go srv.Serve(lis[id])
		t.Cleanup(func() { node.Stop(); srv.Stop(); cl.Close() })
		nodes = append(nodes, node)
	}
	for _, n := range nodes {
		n.Start()
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		leaders := 0
		for _, n := range nodes {
			if n.Status().State == raft.Leader {
				leaders++
			}
		}
		if leaders == 1 {
			idx, _, ok := leaderOf(nodes).Propose([]byte("hi"))
			if !ok {
				continue
			}
			waitCommit(t, nodes, idx)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("no single leader, statuses: %+v %+v %+v", nodes[0].Status(), nodes[1].Status(), nodes[2].Status())
}

func leaderOf(nodes []*raft.Node) *raft.Node {
	for _, n := range nodes {
		if n.Status().State == raft.Leader {
			return n
		}
	}
	return nil
}

func waitCommit(t *testing.T, nodes []*raft.Node, idx uint64) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		done := 0
		for _, n := range nodes {
			if n.Status().CommitIndex >= idx {
				done++
			}
		}
		if done == len(nodes) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("index %d not committed everywhere", idx)
}
