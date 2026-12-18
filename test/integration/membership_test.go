package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Sakshi3027/raft-kv/client"
	"github.com/Sakshi3027/raft-kv/proto/kvpb"
)

// grow a 3 node cluster to 4 over grpc, then replace one of the originals:
// remove it, kill it, and make sure the data and the cluster carry on
func TestReplaceNodeOverGRPC(t *testing.T) {
	dir := t.TempDir()
	nodes, addrs := startClusterIn(t, 3, dir)
	c := client.New(addrs)
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for i := 0; i < 30; i++ { // snapshots every 10, so n4 has to get one
		if err := c.Put(ctx, fmt.Sprintf("k%d", i), []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}

	ids := []string{"n1", "n2", "n3"}
	raftAddrs, clientAddrs := map[string]string{}, map[string]string{}
	for _, n := range nodes {
		m, _, _ := c.Members(ctx)
		for _, x := range m {
			raftAddrs[x.Id], clientAddrs[x.Id] = x.RaftAddr, x.ClientAddr
		}
		_ = n
	}
	rl, kl := listen(t), listen(t)
	raftAddrs["n4"], clientAddrs["n4"] = rl.Addr().String(), kl.Addr().String()
	n4 := startNode(t, "n4", append(ids, "n4"), raftAddrs, clientAddrs, rl, kl, dir, true)
	n4.node.Start()

	members, err := c.AddNode(ctx, &kvpb.NodeInfo{Id: "n4", RaftAddr: raftAddrs["n4"], ClientAddr: clientAddrs["n4"]})
	if err != nil || len(members) != 4 {
		t.Fatalf("add-node: %v %v", members, err)
	}

	// n4 alone must be able to serve the old data once it's caught up
	only4 := client.New([]string{clientAddrs["n4"]})
	defer only4.Close()
	if v, _, err := only4.Get(ctx, "k29"); err != nil || string(v) != "29" {
		t.Fatalf("k29 via n4 = %q, %v", v, err)
	}

	// pick an original follower, take it out and shut it down
	leader := leader(t, nodes)
	var victim *testNode
	for _, n := range nodes {
		if n != leader {
			victim = n
			break
		}
	}
	if members, err = c.RemoveNode(ctx, victim.id); err != nil || len(members) != 3 {
		t.Fatalf("remove-node %s: %v %v", victim.id, members, err)
	}
	victim.kill()

	if err := c.Put(ctx, "after", []byte("replace")); err != nil {
		t.Fatalf("write after replacing a node: %v", err)
	}
	for i := 0; i < 30; i++ {
		if v, _, err := c.Get(ctx, fmt.Sprintf("k%d", i)); err != nil || string(v) != fmt.Sprint(i) {
			t.Fatalf("k%d = %q, %v", i, v, err)
		}
	}
}
