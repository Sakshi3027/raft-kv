package fault

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Sakshi3027/raft-kv/client"
)

// writers keep going while the leader dies. every write that got an OK
// has to still be there afterwards, that's the whole point of raft.
func TestLeaderCrashDuringWrites(t *testing.T) {
	c := NewCluster(t, 3)
	if _, err := c.Leader(3 * time.Second); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var (
		mu    sync.Mutex
		acked = map[string]string{}
		wg    sync.WaitGroup
	)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			cl := client.New(c.ClientAddrs())
			defer cl.Close()
			for i := 0; ctx.Err() == nil; i++ {
				k, v := fmt.Sprintf("w%d-%d", w, i), fmt.Sprintf("v%d", i)
				opCtx, opCancel := context.WithTimeout(ctx, 2*time.Second)
				err := cl.Put(opCtx, k, []byte(v))
				opCancel()
				if err == nil {
					mu.Lock()
					acked[k] = v
					mu.Unlock()
				}
			}
		}(w)
	}

	time.Sleep(700 * time.Millisecond)
	for round := 0; round < 2; round++ {
		l, err := c.Leader(3 * time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("killing leader %s", l)
		c.Kill(l)
		time.Sleep(time.Second)
		c.Restart(l)
		time.Sleep(500 * time.Millisecond)
	}
	cancel()
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(acked) < 20 {
		t.Fatalf("only %d writes went through, cluster was mostly down", len(acked))
	}
	t.Logf("%d acked writes, checking all of them", len(acked))

	cl := client.New(c.ClientAddrs())
	defer cl.Close()
	rctx, rcancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer rcancel()
	for k, want := range acked {
		v, found, err := cl.Get(rctx, k)
		if err != nil {
			t.Fatalf("get %s: %v", k, err)
		}
		if !found || string(v) != want {
			t.Fatalf("lost acked write %s: got %q found=%v", k, v, found)
		}
	}
	c.CheckOneLeaderPerTerm()
}
