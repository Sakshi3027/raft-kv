package raft

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

type countingTransport struct {
	Transport
	appends *atomic.Int64
}

func (c countingTransport) AppendEntries(ctx context.Context, peer string, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	c.appends.Add(1)
	return c.Transport.AppendEntries(ctx, peer, req)
}

func leaseCluster(t *testing.T, leases bool) (*cluster, *atomic.Int64) {
	calls := &atomic.Int64{}
	c := newClusterWrapped(t, 3, func(cfg *Config) { cfg.LeaseReads = leases },
		func(tr Transport) Transport { return countingTransport{Transport: tr, appends: calls} })
	return c, calls
}

// with a lease, reads don't need a round of AppendEntries each
func TestLeaseReadsSkipHeartbeats(t *testing.T) {
	for _, leases := range []bool{false, true} {
		c, calls := leaseCluster(t, leases)
		l := c.leaderNode()
		time.Sleep(150 * time.Millisecond) // a few heartbeats in, lease established
		before := calls.Load()
		for i := 0; i < 200; i++ {
			if _, err := l.ReadIndex(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		extra := calls.Load() - before
		t.Logf("leases=%v: %d AppendEntries during 200 reads", leases, extra)
		if leases && extra > 50 {
			t.Fatalf("lease reads still sent %d AppendEntries", extra)
		}
		if !leases && extra < 200 {
			t.Fatalf("readindex without a lease only sent %d AppendEntries for 200 reads", extra)
		}
	}
}

// cut off, the old leader keeps serving reads only until its lease runs
// out, and that's before anyone else could have been elected
func TestLeaseExpiresWhenCutOff(t *testing.T) {
	c, _ := leaseCluster(t, true)
	old := c.checkOneLeader()
	time.Sleep(100 * time.Millisecond)
	for _, id := range allIDs(c) {
		if id != old.ID {
			c.disconnect(id)
		}
	}
	cutAt := time.Now()
	n := c.node(old.ID)
	var lastOK time.Time
	for time.Since(cutAt) < 400*time.Millisecond {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		if _, err := n.ReadIndex(ctx); err == nil {
			lastOK = time.Now()
		}
		cancel()
	}
	lease := time.Duration(float64(n.cfg.ElectionTimeoutMin) * 0.9)
	if !lastOK.IsZero() && lastOK.Sub(cutAt) > lease {
		t.Fatalf("isolated leader served a lease read %v after being cut off, lease is %v", lastOK.Sub(cutAt), lease)
	}
}

// a node that crashes right after acking the leader comes back and must not
// help elect someone else while that ack can still be holding up a lease
func TestRestartedNodeHoldsVotesUnderLeases(t *testing.T) {
	for _, leases := range []bool{false, true} {
		cfg := DefaultConfig("n1", []string{"n2", "n3"})
		cfg.ElectionTimeoutMin, cfg.ElectionTimeoutMax = time.Hour, time.Hour
		cfg.LeaseReads = leases
		n := NewNode(cfg, nil)
		n.Start()
		got := voteFor(n, 5, "n2")
		n.Stop()
		if got == leases {
			t.Fatalf("leases=%v: vote granted=%v right after start", leases, got)
		}
	}
}
