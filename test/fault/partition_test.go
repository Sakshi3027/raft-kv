package fault

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Sakshi3027/raft-kv/client"
	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/proto/kvpb"
)

func others(all []string, skip ...string) []string {
	var out []string
	for _, id := range all {
		keep := true
		for _, s := range skip {
			if id == s {
				keep = false
			}
		}
		if keep {
			out = append(out, id)
		}
	}
	return out
}

func addrsOf(c *Cluster, ids []string) []string {
	var out []string
	for _, id := range ids {
		out = append(out, c.ClientAddr(id))
	}
	return out
}

// leader gets cut off. it still thinks it's leader for a while, but it
// can't commit anything or serve reads, and the rest elect someone new.
func TestIsolatedLeader(t *testing.T) {
	c := NewCluster(t, 3)
	old, err := c.Leader(3 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c.Net.Isolate(old, c.IDs)

	stuck := client.New([]string{c.ClientAddr(old)})
	defer stuck.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	if err := stuck.Put(ctx, "lost", []byte("x")); err == nil {
		t.Fatal("isolated leader acked a write")
	}
	cancel()

	majority := client.New(addrsOf(c, others(c.IDs, old)))
	defer majority.Close()
	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := majority.Put(ctx, "kept", []byte("y")); err != nil {
		t.Fatalf("majority side couldn't write: %v", err)
	}
	newLeader, err := c.Leader(3 * time.Second)
	if err != nil || newLeader == old {
		t.Fatalf("expected a new leader, got %q (%v)", newLeader, err)
	}

	c.Net.Heal()
	deadline := time.Now().Add(3 * time.Second)
	for {
		s, _ := c.Status(old)
		if s.State == raft.Follower {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("old leader didn't step down after heal: %+v", s)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// reads through the old leader now get redirected and see the new write
	if v, _, err := stuck.Get(ctx, "kept"); err != nil || string(v) != "y" {
		t.Fatalf("kept = %q (%v)", v, err)
	}
	if _, found, _ := stuck.Get(ctx, "lost"); found {
		t.Fatal("write the isolated leader never committed showed up")
	}
	c.CheckOneLeaderPerTerm()
}

// 2 vs 3 in a 5 node cluster: only the 3 side can do anything
func TestFiveNodePartition(t *testing.T) {
	c := NewCluster(t, 5)
	if _, err := c.Leader(3 * time.Second); err != nil {
		t.Fatal(err)
	}
	minority, majority := c.IDs[:2], c.IDs[2:]
	c.Net.Partition(minority, majority)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	maj := client.New(addrsOf(c, majority))
	defer maj.Close()
	for _, k := range []string{"a", "b", "c"} {
		if err := maj.Put(ctx, k, []byte(k)); err != nil {
			t.Fatalf("majority write %s: %v", k, err)
		}
	}

	// talk to the minority nodes directly. (raftctl would just follow the
	// NOT_LEADER hint over to the majority, client traffic isn't partitioned)
	for _, id := range minority {
		conn, err := grpc.NewClient(c.ClientAddr(id), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		kvc := kvpb.NewKVClient(conn)
		rctx, rcancel := context.WithTimeout(context.Background(), 3*time.Second)
		put, err := kvc.Put(rctx, &kvpb.PutRequest{Key: "nope", Value: []byte("x")})
		if err == nil && put.Status == kvpb.Status_OK {
			t.Fatalf("%s (minority) acked a write", id)
		}
		get, err := kvc.Get(rctx, &kvpb.GetRequest{Key: "a"})
		if err == nil && get.Status == kvpb.Status_OK {
			t.Fatalf("%s (minority) served a read", id)
		}
		rcancel()
		conn.Close()
	}

	c.Net.Heal()
	all := client.New(c.ClientAddrs())
	defer all.Close()
	for _, k := range []string{"a", "b", "c"} {
		if v, _, err := all.Get(ctx, k); err != nil || string(v) != k {
			t.Fatalf("%s = %q (%v) after heal", k, v, err)
		}
	}
	if _, found, _ := all.Get(ctx, "nope"); found {
		t.Fatal("write sent to the minority showed up after heal")
	}
	// minority nodes catch up
	leader, _ := c.Leader(3 * time.Second)
	ls, _ := c.Status(leader)
	deadline := time.Now().Add(5 * time.Second)
	for _, id := range minority {
		for {
			s, _ := c.Status(id)
			if s.CommitIndex >= ls.CommitIndex {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s stuck at commit %d, leader at %d", id, s.CommitIndex, ls.CommitIndex)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	c.CheckOneLeaderPerTerm()
}

// lossy, slow network: still has to work, just slower
func TestFlakyNetwork(t *testing.T) {
	c := NewCluster(t, 3)
	c.Net.SetDropRate(0.1)
	c.Net.SetLatency(1*time.Millisecond, 15*time.Millisecond)

	cl := client.New(c.ClientAddrs())
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := 0; i < 50; i++ {
		k := string(rune('a' + i%26))
		if err := cl.Put(ctx, k, []byte{byte(i)}); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	v, _, err := cl.Get(ctx, "x") // last write to x was i=49
	if err != nil || len(v) != 1 || v[0] != 49 {
		t.Fatalf("x = %v (%v)", v, err)
	}
	c.CheckOneLeaderPerTerm()
}
