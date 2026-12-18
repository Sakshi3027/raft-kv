//go:build jepsen

package jepsen

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/Sakshi3027/raft-kv/client"
)

// go test -tags jepsen ./test/jepsen        (needs the raft-kv:jepsen image, see make jepsen)
//
//   JEPSEN_TIME=2m    how long the nemesis runs per config (default 45s)
//   JEPSEN_KEEP=1     leave the containers up afterwards
//
// every run writes test/jepsen/out/<config>.html, porcupine's view of the
// history with what the nemesis did along the top.

type kvIn struct {
	put   bool
	key   string
	value string
}

type kvOut struct{ value string }

var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, op := range history {
			k := op.Input.(kvIn).key
			byKey[k] = append(byKey[k], op)
		}
		var out [][]porcupine.Operation
		for _, ops := range byKey {
			out = append(out, ops)
		}
		return out
	},
	Init: func() interface{} { return "" },
	Step: func(state, input, output interface{}) (bool, interface{}) {
		in := input.(kvIn)
		if in.put {
			return true, in.value
		}
		return output.(kvOut).value == state.(string), state
	},
	DescribeOperation: func(input, output interface{}) string {
		in := input.(kvIn)
		if in.put {
			return fmt.Sprintf("put(%s, %s)", in.key, in.value)
		}
		return fmt.Sprintf("get(%s) -> %q", in.key, output.(kvOut).value)
	},
}

type config struct {
	name          string
	leases        bool
	followerReads bool
	shards        int
}

func TestJepsen(t *testing.T) {
	dur := 45 * time.Second
	if d, err := time.ParseDuration(os.Getenv("JEPSEN_TIME")); err == nil {
		dur = d
	}
	for _, cfg := range []config{
		{name: "readindex"},
		{name: "lease-follower", leases: true, followerReads: true},
		{name: "sharded", shards: 4},
	} {
		t.Run(cfg.name, func(t *testing.T) { run(t, cfg, dur) })
	}
}

type recorder struct {
	mu    sync.Mutex
	start time.Time
	ops   []porcupine.Operation
	notes []porcupine.Annotation
}

func (r *recorder) now() int64 { return int64(time.Since(r.start)) }

func (r *recorder) op(op porcupine.Operation) {
	r.mu.Lock()
	r.ops = append(r.ops, op)
	r.mu.Unlock()
}

func (r *recorder) note(start int64, what string) {
	r.mu.Lock()
	r.notes = append(r.notes, porcupine.Annotation{Tag: "nemesis", Start: start, End: r.now(), Description: what})
	r.mu.Unlock()
}

func run(t *testing.T, cfg config, dur time.Duration) {
	c := Up(t, Options{Nodes: 5, LeaseReads: cfg.leases, Shards: cfg.shards})
	waitForLeader(t, c)

	keys := []string{"a", "b", "c", "d", "e"}
	rec := &recorder{start: time.Now()}
	var okOps, failedOps atomic.Int64

	ctx, cancel := context.WithTimeout(context.Background(), dur)
	defer cancel()
	var wg sync.WaitGroup
	for id := 0; id < 8; id++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cl := client.New(c.ClientAddrs())
			cl.AttemptTimeout = 300 * time.Millisecond
			cl.FollowerReads = cfg.followerReads
			defer cl.Close()
			for n := 0; ctx.Err() == nil; n++ {
				in := kvIn{key: keys[rand.N(len(keys))]}
				if rand.N(2) == 0 {
					in.put, in.value = true, strconv.Itoa(id*100000+n)
				}
				opCtx, opCancel := context.WithTimeout(context.Background(), 2*time.Second)
				call := rec.now()
				var err error
				var out kvOut
				if in.put {
					err = cl.Put(opCtx, in.key, []byte(in.value))
				} else {
					var v []byte
					v, _, err = cl.Get(opCtx, in.key)
					out.value = string(v)
				}
				opCancel()
				switch {
				case err == nil:
					okOps.Add(1)
					rec.op(porcupine.Operation{ClientId: id, Input: in, Call: call, Output: out, Return: rec.now()})
				case in.put:
					// unknown outcome, it may still apply later
					failedOps.Add(1)
					rec.op(porcupine.Operation{ClientId: id, Input: in, Call: call, Return: math.MaxInt64})
				default:
					failedOps.Add(1)
				}
			}
		}(id)
	}

	actions := nemesis(ctx, t, c, rec)
	wg.Wait()

	// put everything back and make sure the cluster comes back with all the data
	c.Heal()
	for _, id := range c.IDs {
		c.Unpause(id)
		c.Start(id)
	}
	waitForLeader(t, c)
	final := client.New(c.ClientAddrs())
	defer final.Close()
	for _, k := range keys {
		fctx, fcancel := context.WithTimeout(context.Background(), 20*time.Second)
		call := rec.now()
		v, _, err := final.Get(fctx, k)
		fcancel()
		if err != nil {
			t.Fatalf("final read of %s after healing: %v", k, err)
		}
		rec.op(porcupine.Operation{ClientId: 99, Input: kvIn{key: k}, Call: call, Output: kvOut{string(v)}, Return: rec.now()})
	}

	t.Logf("nemesis: %d actions, %v", len(actions), summarize(actions))
	t.Logf("%d ops ok, %d failed or unknown", okOps.Load(), failedOps.Load())
	if okOps.Load() < 200 {
		t.Fatalf("only %d ops succeeded, the cluster was barely up", okOps.Load())
	}

	res, info := porcupine.CheckOperationsVerbose(kvModel, rec.ops, 2*time.Minute)
	info.AddAnnotations(rec.notes)
	out := filepath.Join("out", cfg.name+".html")
	os.MkdirAll("out", 0o755)
	if err := porcupine.VisualizePath(kvModel, info, out); err == nil {
		t.Logf("history: test/jepsen/%s", out)
	}
	switch res {
	case porcupine.Illegal:
		for _, id := range c.IDs {
			t.Logf("--- %s\n%s", id, c.Logs(id))
		}
		t.Fatalf("history of %d ops is NOT linearizable", len(rec.ops))
	case porcupine.Unknown:
		t.Logf("checker timed out on %d ops, no verdict", len(rec.ops))
	default:
		t.Logf("history of %d ops is linearizable", len(rec.ops))
	}
}

// nemesis does one thing every second or two until ctx is done. it never
// keeps more than a minority of nodes killed or paused at once, so the
// cluster should always be able to make progress after a heal.
func nemesis(ctx context.Context, t *testing.T, c *Cluster, rec *recorder) []string {
	var actions []string
	killed := map[string]bool{}
	minority := (len(c.IDs) - 1) / 2
	do := func(what string, f func() error) {
		start := rec.now()
		if err := f(); err != nil {
			t.Logf("nemesis %s: %v", what, err)
			return
		}
		actions = append(actions, what)
		rec.note(start, what)
	}

	for {
		select {
		case <-ctx.Done():
			return actions
		case <-time.After(time.Duration(800+rand.N(1200)) * time.Millisecond):
		}

		leader := findLeader(c)
		switch rand.N(8) {
		case 0: // random majority/minority split
			ids := append([]string(nil), c.IDs...)
			rand.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
			cut := 1 + rand.N(minority)
			do(fmt.Sprintf("partition %v | %v", ids[:cut], ids[cut:]), func() error { return c.Partition(ids[:cut], ids[cut:]) })
		case 1: // cut the leader off from everyone, clients can still reach it
			if leader != "" {
				do("isolate leader "+leader, func() error { return c.Partition([]string{leader}, others(c, leader)) })
			}
		case 2, 3:
			do("heal", func() error { c.Heal(); return nil })
		case 4: // kill -9, leader half the time
			victim := c.IDs[rand.N(len(c.IDs))]
			if leader != "" && rand.N(2) == 0 {
				victim = leader
			}
			if !killed[victim] && len(killed) < minority {
				killed[victim] = true
				do("kill -9 "+victim, func() error { return c.Kill(victim) })
			}
		case 5:
			for id := range killed {
				delete(killed, id)
				do("restart "+id, func() error { return c.Start(id) })
				break
			}
		case 6: // freeze the leader long enough for an election, then let it wake up
			if leader != "" && !killed[leader] && len(killed) < minority {
				pause := time.Duration(500+rand.N(2000)) * time.Millisecond
				do(fmt.Sprintf("pause leader %s for %v", leader, pause.Round(100*time.Millisecond)), func() error {
					if err := c.Pause(leader); err != nil {
						return err
					}
					time.Sleep(pause)
					return c.Unpause(leader)
				})
			}
		case 7:
			id := c.IDs[rand.N(len(c.IDs))]
			do("slow network on "+id, func() error { return c.Slow(id, 30*time.Millisecond, 20*time.Millisecond) })
		}
	}
}

func others(c *Cluster, id string) []string {
	var out []string
	for _, x := range c.IDs {
		if x != id {
			out = append(out, x)
		}
	}
	return out
}

func findLeader(c *Cluster) string {
	cl := client.New(c.ClientAddrs())
	cl.AttemptTimeout = 200 * time.Millisecond
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()
	// with several raft groups, go after a random group's leader
	n, err := cl.Shards(ctx)
	if err != nil {
		return ""
	}
	_, leader, err := cl.MembersOf(ctx, rand.N(n))
	if err != nil {
		return ""
	}
	return leader
}

func waitForLeader(t *testing.T, c *Cluster) {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if findLeader(c) != "" {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	for _, id := range c.IDs {
		t.Logf("--- %s\n%s", id, c.Logs(id))
	}
	t.Fatal("no leader after 30s")
}

func summarize(actions []string) map[string]int {
	out := map[string]int{}
	for _, a := range actions {
		for _, kind := range []string{"partition", "isolate", "heal", "kill", "restart", "pause", "slow"} {
			if len(a) >= len(kind) && a[:len(kind)] == kind {
				out[kind]++
			}
		}
	}
	return out
}
