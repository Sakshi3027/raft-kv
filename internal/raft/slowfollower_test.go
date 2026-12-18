package raft

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

// slowDisk makes one follower take a while to answer any AppendEntries that
// carries entries, like a follower fsyncing a big batch. it records how often
// the leader sent it the exact same batch again.
type slowDisk struct {
	Transport
	delay time.Duration
	slow  *atomic.Value // id of the slow follower, picked once a leader exists

	mu      *sync.Mutex
	seen    map[string]int
	resends *int
}

func (s slowDisk) AppendEntries(ctx context.Context, peer string, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	if slow, _ := s.slow.Load().(string); peer != slow || len(req.Entries) == 0 {
		return s.Transport.AppendEntries(ctx, peer, req)
	}
	key := fmt.Sprintf("%d/%d/%d", req.Term, req.PrevLogIndex, len(req.Entries))
	s.mu.Lock()
	s.seen[key]++
	if s.seen[key] > 1 {
		*s.resends++
	}
	s.mu.Unlock()
	resp, err := s.Transport.AppendEntries(ctx, peer, req) // the follower does the work...
	select {
	case <-time.After(s.delay): // ...but takes this long to answer
	case <-ctx.Done():
		return nil, ctx.Err() // leader gave up waiting, the answer is lost
	}
	return resp, err
}

// a follower that needs longer than a heartbeat to write a batch must still
// catch up without the leader timing out and resending every batch
func TestSlowFollowerCatchesUp(t *testing.T) {
	var mu sync.Mutex
	resends := 0
	slow := &atomic.Value{}
	seen := map[string]int{}
	c := newClusterWrapped(t, 3, func(cfg *Config) { cfg.MaxBatch = 32 },
		func(tr Transport) Transport {
			return slowDisk{Transport: tr, delay: 80 * time.Millisecond, slow: slow, mu: &mu, seen: seen, resends: &resends}
		})
	leader := c.node(c.checkOneLeader().ID)
	// whoever won, slow down one of the others
	follower := "n1"
	for _, id := range []string{"n1", "n2", "n3"} {
		if id != leader.cfg.ID {
			follower = id
		}
	}
	slow.Store(follower)
	start := time.Now()
	var last uint64
	for i := 0; i < 300; i++ {
		idx, _, ok := leader.Propose([]byte(fmt.Sprintf("x%d", i)))
		if !ok {
			t.Fatal("leader changed during the test")
		}
		last = idx
	}
	c.waitCommitted(last, 2)
	deadline := time.Now().Add(10 * time.Second)
	for {
		leader.mu.Lock()
		match := leader.matchIndex[follower]
		leader.mu.Unlock()
		if match >= last {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s only got to %d of %d", follower, match, last)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Logf("%s caught up %d entries in %v", follower, last, time.Since(start).Round(time.Millisecond))
	mu.Lock()
	defer mu.Unlock()
	if resends > 0 {
		t.Fatalf("leader sent the same batch to %s again %d times, its rpc timeout is shorter than a batch write", follower, resends)
	}
}
