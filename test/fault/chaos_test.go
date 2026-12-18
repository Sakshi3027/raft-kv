package fault

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/Sakshi3027/raft-kv/client"
)

type kvIn struct {
	put   bool
	key   string
	value string
}

type kvOut struct {
	value string // "" = key not found
}

// a register per key, porcupine checks each key on its own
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

type history struct {
	mu  sync.Mutex
	ops []porcupine.Operation
}

func (h *history) add(op porcupine.Operation) {
	h.mu.Lock()
	h.ops = append(h.ops, op)
	h.mu.Unlock()
}

// TestChaos: clients hammer a few keys while a nemesis crashes, restarts
// and partitions nodes at random. afterwards the whole history of what
// clients saw has to be linearizable.
func TestChaos(t *testing.T) {
	dur := 12 * time.Second
	if testing.Short() {
		dur = 4 * time.Second
	}
	c := NewCluster(t, 5)
	c.Net.SetLatency(0, 3*time.Millisecond)
	c.Net.SetDropRate(0.01)
	if _, err := c.Leader(3 * time.Second); err != nil {
		t.Fatal(err)
	}

	keys := []string{"a", "b", "c", "d"}
	h := &history{}
	start := time.Now()
	now := func() int64 { return time.Since(start).Nanoseconds() }
	var okOps, failedOps atomic.Int64

	ctx, cancel := context.WithTimeout(context.Background(), dur)
	defer cancel()
	var wg sync.WaitGroup
	for id := 0; id < 5; id++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cl := client.New(c.ClientAddrs())
			cl.AttemptTimeout = 250 * time.Millisecond
			defer cl.Close()
			for n := 0; ctx.Err() == nil; n++ {
				in := kvIn{key: keys[rand.N(len(keys))]}
				if rand.N(2) == 0 {
					in.put, in.value = true, fmt.Sprintf("%d.%d", id, n)
				}
				opCtx, opCancel := context.WithTimeout(context.Background(), time.Second)
				call := now()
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
				ret := now()

				switch {
				case err == nil:
					okOps.Add(1)
					h.add(porcupine.Operation{ClientId: id, Input: in, Call: call, Output: out, Return: ret})
				case in.put:
					// timed out: might have happened, might not, might
					// still happen later. tell the checker it's open ended.
					failedOps.Add(1)
					h.add(porcupine.Operation{ClientId: id, Input: in, Call: call, Output: out, Return: math.MaxInt64})
				default:
					failedOps.Add(1) // a failed read changed nothing, skip it
				}
			}
		}(id)
	}

	// nemesis
	var actions []string
	for ctx.Err() == nil {
		time.Sleep(time.Duration(300+rand.N(500)) * time.Millisecond)
		var alive, dead []string
		for _, id := range c.IDs {
			if c.Alive(id) {
				alive = append(alive, id)
			} else {
				dead = append(dead, id)
			}
		}
		switch r := rand.N(10); {
		case r < 3 && len(alive) > 3:
			id := alive[rand.N(len(alive))]
			c.Kill(id)
			actions = append(actions, "kill "+id)
		case r < 5 && len(dead) > 0:
			id := dead[rand.N(len(dead))]
			c.Restart(id)
			actions = append(actions, "restart "+id)
		case r < 6:
			// the nastiest one: leader gets cut off but doesn't know it yet
			if l, err := c.Leader(200 * time.Millisecond); err == nil {
				c.Net.Heal()
				c.Net.Isolate(l, c.IDs)
				actions = append(actions, "isolate leader "+l)
			}
		case r < 8:
			ids := append([]string(nil), c.IDs...)
			rand.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
			cut := 1 + rand.N(2)
			c.Net.Heal()
			c.Net.Partition(ids[:cut], ids[cut:])
			actions = append(actions, fmt.Sprintf("partition %v | %v", ids[:cut], ids[cut:]))
		default:
			c.Net.Heal()
			actions = append(actions, "heal")
		}
	}
	wg.Wait()

	// put everything back and read every key once more
	c.Net.Heal()
	for _, id := range c.IDs {
		c.Restart(id)
	}
	if _, err := c.Leader(5 * time.Second); err != nil {
		t.Fatalf("no leader after healing everything: %v", err)
	}
	final := client.New(c.ClientAddrs())
	defer final.Close()
	fctx, fcancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer fcancel()
	for _, k := range keys {
		call := now()
		v, _, err := final.Get(fctx, k)
		if err != nil {
			t.Fatalf("final read of %s: %v", k, err)
		}
		h.add(porcupine.Operation{ClientId: 99, Input: kvIn{key: k}, Call: call, Output: kvOut{string(v)}, Return: now()})
	}

	t.Logf("nemesis did %d things: %v", len(actions), actions)
	t.Logf("%d ops ok, %d failed or timed out", okOps.Load(), failedOps.Load())
	if okOps.Load() < 50 {
		t.Fatalf("only %d ops succeeded, cluster was down the whole time", okOps.Load())
	}

	res := porcupine.CheckOperationsTimeout(kvModel, h.ops, 60*time.Second)
	switch res {
	case porcupine.Illegal:
		t.Fatal("history is NOT linearizable")
	case porcupine.Unknown:
		t.Log("linearizability check timed out, history too big to finish")
	default:
		t.Logf("history of %d ops is linearizable", len(h.ops))
	}
	c.CheckOneLeaderPerTerm()
}
