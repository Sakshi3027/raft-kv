package sim

import (
	"context"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/Sakshi3027/raft-kv/proto/kvpb"
	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

var seedFlag = flag.Uint64("seed", 0, "replay one seed")

// how many seeds to run: -seed wins, then $SIM_SEEDS, then 5 with -short or 25
func seeds(t *testing.T) []uint64 {
	if *seedFlag != 0 {
		return []uint64{*seedFlag}
	}
	n := 25
	if testing.Short() {
		n = 5
	}
	if v, err := strconv.Atoi(os.Getenv("SIM_SEEDS")); err == nil {
		n = v
	}
	base := uint64(time.Now().UnixNano())
	if v, err := strconv.ParseUint(os.Getenv("SIM_BASE_SEED"), 10, 64); err == nil {
		base = v
	}
	out := make([]uint64, n)
	for i := range out {
		out[i] = base + uint64(i)
	}
	return out
}

func TestSimulation(t *testing.T) {
	for _, seed := range seeds(t) {
		seed := seed
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			if err := runSeed(t, seed); err != nil {
				t.Fatalf("%v\nreplay with: go test ./test/sim -run TestSimulation -seed=%d -v", err, seed)
			}
		})
	}
}

type in struct {
	put   bool
	key   string
	value string
}

type out struct{ value string }

var model = porcupine.Model{
	Partition: func(h []porcupine.Operation) [][]porcupine.Operation {
		by := map[string][]porcupine.Operation{}
		for _, op := range h {
			by[op.Input.(in).key] = append(by[op.Input.(in).key], op)
		}
		var res [][]porcupine.Operation
		for _, ops := range by {
			res = append(res, ops)
		}
		return res
	},
	Init: func() interface{} { return "" },
	Step: func(state, input, output interface{}) (bool, interface{}) {
		i := input.(in)
		if i.put {
			return true, i.value
		}
		return output.(out).value == state.(string), state
	},
}

func runSeed(t *testing.T, seed uint64) error {
	rng := rand.New(rand.NewPCG(seed, 0))
	size := 3 + 2*rng.IntN(2)           // 3 or 5 nodes
	leases, followers := rng.IntN(2) == 0, rng.IntN(2) == 0
	c, err := NewCluster(seed, size, 1, func(c *Cluster) { c.Leases, c.FollowerReads = leases, followers })
	total := size + 1 // plus one spare the nemesis can add
	if err != nil {
		return err
	}
	defer c.Close()

	// how hostile this run is also comes from the seed
	drop, dup := rng.Float64()*0.1, rng.Float64()*0.1
	c.Net.SetFaults(drop, dup, time.Duration(rng.IntN(5))*time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	watchCtx, stopWatch := context.WithCancel(context.Background())
	defer stopWatch()
	go c.watch(watchCtx)

	start := time.Now()
	now := func() int64 { return int64(time.Since(start)) }
	var hmu sync.Mutex
	var history []porcupine.Operation
	keys := []string{"a", "b", "c"}

	var wg sync.WaitGroup
	for cl := 0; cl < 4; cl++ {
		crng := rand.New(rand.NewPCG(seed, uint64(100+cl)))
		wg.Add(1)
		go func(cl int) {
			defer wg.Done()
			for n := uint64(1); ctx.Err() == nil; n++ {
				op := in{key: keys[crng.IntN(len(keys))]}
				if crng.IntN(2) == 0 {
					op.put, op.value = true, fmt.Sprintf("%d.%d", cl, n)
				}
				call := now()
				res, ok := c.do(crng, fmt.Sprintf("c%d", cl), n, op)
				ret := now()
				switch {
				case ok:
					hmu.Lock()
					history = append(history, porcupine.Operation{ClientId: cl, Input: op, Call: call, Output: res, Return: ret})
					hmu.Unlock()
				case op.put: // might still apply later
					hmu.Lock()
					history = append(history, porcupine.Operation{ClientId: cl, Input: op, Call: call, Output: res, Return: math.MaxInt64})
					hmu.Unlock()
				}
			}
		}(cl)
	}

	// nemesis
	nrng := rand.New(rand.NewPCG(seed, 2))
	changes := 0
	for ctx.Err() == nil {
		time.Sleep(time.Duration(50+nrng.IntN(150)) * time.Millisecond)
		var alive []string
		for _, id := range c.IDs {
			if c.Alive(id) {
				alive = append(alive, id)
			}
		}
		switch r := nrng.IntN(12); {
		case r >= 10:
			changes += c.changeMembership(nrng)
		case r < 3 && len(alive) > total/2+1:
			c.Crash(alive[nrng.IntN(len(alive))])
		case r < 5:
			for _, id := range c.IDs {
				if !c.Alive(id) {
					if err := c.Restart(id); err != nil {
						return err
					}
					break
				}
			}
		case r < 8:
			ids := append([]string(nil), c.IDs...)
			nrng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
			cut := 1 + nrng.IntN(total/2)
			c.Net.Heal()
			c.Net.Partition(ids[:cut], ids[cut:])
		default:
			c.Net.Heal()
		}
	}
	wg.Wait()

	// calm everything down and read every key once more
	c.Net.Heal()
	c.Net.SetFaults(0, 0, 0)
	for _, id := range c.IDs {
		if err := c.Restart(id); err != nil {
			return err
		}
	}
	frng := rand.New(rand.NewPCG(seed, 3))
	for _, k := range keys {
		call := now()
		res, ok := c.doFor(frng, "final", uint64(1), in{key: k}, 5*time.Second)
		if !ok {
			return fmt.Errorf("cluster never recovered, final read of %s failed. nodes: %s", k, c.describe())
		}
		history = append(history, porcupine.Operation{ClientId: 99, Input: in{key: k}, Call: call, Output: res, Return: now()})
	}

	if errs := c.Errors(); len(errs) > 0 {
		return fmt.Errorf("invariant broken: %v", errs)
	}
	if porcupine.CheckOperationsTimeout(model, history, 30*time.Second) == porcupine.Illegal {
		return fmt.Errorf("history of %d ops is not linearizable (leases=%v follower-reads=%v)", len(history), leases, followers)
	}
	t.Logf("%d nodes, leases=%v follower-reads=%v, %d membership changes, %.0f%% drops, %.0f%% duplicates, %d ops, linearizable", size, leases, followers, changes, drop*100, dup*100, len(history))
	return nil
}

func (c *Cluster) do(rng *rand.Rand, client string, seq uint64, op in) (out, bool) {
	return c.doFor(rng, client, seq, op, 400*time.Millisecond)
}

// doFor is a tiny client: pick a node, follow NOT_LEADER hints, retry the
// same request (same client id + seq, so a retried write applies once)
func (c *Cluster) doFor(rng *rand.Rand, client string, seq uint64, op in, budget time.Duration) (out, bool) {
	deadline := time.Now().Add(budget)
	target := c.IDs[rng.IntN(len(c.IDs))]
	for time.Now().Before(deadline) {
		srv := c.server(target)
		if srv == nil {
			target = c.IDs[rng.IntN(len(c.IDs))]
			time.Sleep(5 * time.Millisecond)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		st := kvpb.Status_TIMEOUT
		var hint string
		var res out
		if op.put {
			r, err := srv.Put(ctx, &kvpb.PutRequest{Key: op.key, Value: []byte(op.value), ClientId: client, Seq: seq})
			if err == nil {
				st, hint = r.Status, r.LeaderHint
			}
		} else {
			r, err := srv.Get(ctx, &kvpb.GetRequest{Key: op.key, AllowFollower: c.FollowerReads})
			if err == nil {
				st, hint, res = r.Status, r.LeaderHint, out{string(r.Value)}
			}
		}
		cancel()
		if st == kvpb.Status_OK {
			return res, true
		}
		if st == kvpb.Status_NOT_LEADER && hint != "" && hint != target {
			target = hint
			continue
		}
		target = c.IDs[rng.IntN(len(c.IDs))]
		time.Sleep(5 * time.Millisecond)
	}
	return out{}, false
}

// changeMembership adds the spare or removes someone, whatever the current
// leader will take. returns 1 if a change committed.
func (c *Cluster) changeMembership(rng *rand.Rand) int {
	l := c.leader()
	if l == nil {
		return 0
	}
	members := map[string]bool{}
	for _, m := range l.Members() {
		members[m.Id] = true
	}
	var in, out []string
	for _, id := range c.IDs {
		if members[id] {
			in = append(in, id)
		} else {
			out = append(out, id)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	var err error
	if len(out) > 0 && (len(in) <= 3 || rng.IntN(2) == 0) {
		err = l.AddMember(ctx, &raftpb.Member{Id: out[rng.IntN(len(out))]})
	} else if len(in) > 3 {
		err = l.RemoveMember(ctx, in[rng.IntN(len(in))])
	} else {
		return 0
	}
	if err != nil {
		return 0
	}
	return 1
}
