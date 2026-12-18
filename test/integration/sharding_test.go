package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Sakshi3027/raft-kv/client"
	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/internal/shard"
)

// 3 nodes, 4 raft groups. writes spread over every group, and killing the
// node that leads the most groups loses nothing.
func TestShardedCluster(t *testing.T) {
	const shards, keys = 4, 200
	nodes, addrs := startSharded(t, 3, t.TempDir(), shards, 0)
	c := client.New(addrs)
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if n, err := c.Shards(ctx); err != nil || n != shards {
		t.Fatalf("client sees %d shards (err %v), want %d", n, err, shards)
	}

	perGroup := make([]int, shards)
	for i := 0; i < keys; i++ {
		k := fmt.Sprintf("user:%d", i)
		if err := c.Put(ctx, k, []byte(fmt.Sprint(i))); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
		perGroup[shard.For(k, shards)]++
	}

	// every group got its share of the log, on its own
	for g := 0; g < shards; g++ {
		var leader *raft.Node
		for _, n := range nodes {
			if n.groups[g].Status().State == raft.Leader {
				leader = n.groups[g]
			}
		}
		if leader == nil {
			t.Fatalf("group %d has no leader", g)
		}
		// one no-op per term plus the writes that hash here
		if got := leader.Status().CommitIndex; got < uint64(perGroup[g]) {
			t.Fatalf("group %d committed %d entries, but %d keys hash to it", g, got, perGroup[g])
		}
	}

	// kill whoever leads the most groups
	var victim *testNode
	most := -1
	for _, n := range nodes {
		led := 0
		for _, g := range n.groups {
			if g.Status().State == raft.Leader {
				led++
			}
		}
		if led > most {
			victim, most = n, led
		}
	}
	victim.kill()
	t.Logf("killed %s, it led %d of %d groups", victim.id, most, shards)

	for i := 0; i < keys; i++ {
		k := fmt.Sprintf("user:%d", i)
		v, found, err := c.Get(ctx, k)
		if err != nil || !found || string(v) != fmt.Sprint(i) {
			t.Fatalf("get %s after kill = %q %v %v", k, v, found, err)
		}
	}
	if err := c.Put(ctx, "after", []byte("kill")); err != nil {
		t.Fatalf("write after kill: %v", err)
	}
}

// 6 nodes, 6 groups of 3: every node hosts half the groups. a client talking
// to a node that doesn't host a key's group gets sent to one that does.
func TestPlacedGroups(t *testing.T) {
	const shards, keys = 6, 120
	nodes, addrs := startSharded(t, 6, "", shards, 3)
	for _, n := range nodes {
		hosted := 0
		for _, g := range n.groups {
			if g != nil {
				hosted++
			}
		}
		if hosted != 3 {
			t.Fatalf("%s hosts %d groups, want 3", n.id, hosted)
		}
	}

	// a client that only knows one node still reaches every group
	c := client.New(addrs[:1])
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := 0; i < keys; i++ {
		k := fmt.Sprintf("k%d", i)
		if err := c.Put(ctx, k, []byte(k)); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}
	for i := 0; i < keys; i++ {
		k := fmt.Sprintf("k%d", i)
		if v, _, err := c.Get(ctx, k); err != nil || string(v) != k {
			t.Fatalf("get %s = %q %v", k, v, err)
		}
	}
}
