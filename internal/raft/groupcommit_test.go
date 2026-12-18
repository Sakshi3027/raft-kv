package raft

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Sakshi3027/raft-kv/internal/storage"
	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

type countingStorage struct {
	*storage.Badger
	appends atomic.Int64
}

func (c *countingStorage) AppendLog(e []*raftpb.LogEntry) error {
	c.appends.Add(1)
	return c.Badger.AppendLog(e)
}

// lots of concurrent proposals should share disk writes instead of paying
// one fsync each, on the leader and on the followers
func TestGroupCommitBatchesWrites(t *testing.T) {
	stores := map[string]*countingStorage{}
	for i := 1; i <= 3; i++ {
		b, err := storage.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { b.Close() })
		stores[fmt.Sprintf("n%d", i)] = &countingStorage{Badger: b}
	}
	c := newClusterWith(t, 3, func(cfg *Config) { cfg.Storage = stores[cfg.ID] })
	l := c.checkOneLeader()
	leader := c.node(l.ID)
	before := stores[l.ID].appends.Load()

	const n = 500
	var wg sync.WaitGroup
	var last atomic.Uint64
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if idx, _, ok := leader.Propose([]byte(fmt.Sprint(i))); ok {
				for {
					cur := last.Load()
					if idx <= cur || last.CompareAndSwap(cur, idx) {
						break
					}
				}
			}
		}(i)
	}
	wg.Wait()
	c.waitCommitted(last.Load(), 3)
	c.checkLogsMatch(allIDs(c)...)

	writes := stores[l.ID].appends.Load() - before
	t.Logf("%d proposals, %d disk writes on the leader", n, writes)
	if writes >= n/2 {
		t.Fatalf("leader did %d disk writes for %d proposals, not batching", writes, n)
	}
}
