// Command loadgen hammers a raft-kv cluster and reports throughput and
// latency percentiles for reads and writes.
//
//	go run ./bench/loadgen -addrs localhost:8001,localhost:8002,localhost:8003 -clients 16 -duration 20s
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Sakshi3027/raft-kv/client"
)

type opStats struct {
	Count     int     `json:"count"`
	Errors    int     `json:"errors"`
	PerSec    float64 `json:"per_sec"`
	P50Ms     float64 `json:"p50_ms"`
	P95Ms     float64 `json:"p95_ms"`
	P99Ms     float64 `json:"p99_ms"`
	latencies []time.Duration
}

type result struct {
	Label     string  `json:"label"`
	Nodes     int     `json:"nodes"`
	Clients   int     `json:"clients"`
	Duration  float64 `json:"duration_s"`
	ReadRatio float64 `json:"read_ratio"`
	ValueSize int     `json:"value_size"`
	TotalOps  float64 `json:"total_ops_per_sec"`
	Reads     opStats `json:"reads"`
	Writes    opStats `json:"writes"`
}

func main() {
	addrs := flag.String("addrs", "localhost:8001,localhost:8002,localhost:8003", "client api addresses")
	clients := flag.Int("clients", 16, "concurrent clients, each does one request at a time")
	duration := flag.Duration("duration", 20*time.Second, "how long to run")
	warmup := flag.Duration("warmup", 2*time.Second, "run this long first without recording")
	ratio := flag.Float64("ratio", 0.5, "fraction of reads, 0..1")
	keys := flag.Int("keys", 1000, "size of the keyspace")
	valueSize := flag.Int("value-size", 128, "bytes per value")
	label := flag.String("label", "", "name for this run in the json")
	nodes := flag.Int("nodes", 0, "cluster size, just recorded in the json")
	out := flag.String("out", "", "write results as json here")
	follower := flag.Bool("follower", false, "send gets to any node (follower reads)")
	flag.Parse()

	value := []byte(strings.Repeat("x", *valueSize))
	addrList := strings.Split(*addrs, ",")

	var (
		mu        sync.Mutex
		reads     opStats
		writes    opStats
		recording bool
	)
	ctx, cancel := context.WithTimeout(context.Background(), *warmup+*duration)
	defer cancel()
	time.AfterFunc(*warmup, func() { mu.Lock(); recording = true; mu.Unlock() })

	var wg sync.WaitGroup
	for i := 0; i < *clients; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := client.New(addrList)
			c.FollowerReads = *follower
			defer c.Close()
			for ctx.Err() == nil {
				key := fmt.Sprintf("key-%d", rand.N(*keys))
				isRead := rand.Float64() < *ratio
				start := time.Now()
				var err error
				if isRead {
					_, _, err = c.Get(ctx, key)
				} else {
					err = c.Put(ctx, key, value)
				}
				took := time.Since(start)
				if ctx.Err() != nil {
					return // cut off by the end of the run, don't count it
				}

				mu.Lock()
				if recording {
					s := &writes
					if isRead {
						s = &reads
					}
					if err != nil {
						s.Errors++
					} else {
						s.Count++
						s.latencies = append(s.latencies, took)
					}
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	secs := duration.Seconds()
	finish(&reads, secs)
	finish(&writes, secs)
	r := result{
		Label: *label, Nodes: *nodes, Clients: *clients, Duration: secs,
		ReadRatio: *ratio, ValueSize: *valueSize,
		TotalOps: reads.PerSec + writes.PerSec, Reads: reads, Writes: writes,
	}

	fmt.Printf("%s clients=%d  total %.0f ops/s\n", *label, *clients, r.TotalOps)
	fmt.Printf("  reads   %7.0f/s  p50 %6.2fms  p95 %6.2fms  p99 %6.2fms  errors %d\n", reads.PerSec, reads.P50Ms, reads.P95Ms, reads.P99Ms, reads.Errors)
	fmt.Printf("  writes  %7.0f/s  p50 %6.2fms  p95 %6.2fms  p99 %6.2fms  errors %d\n", writes.PerSec, writes.P50Ms, writes.P95Ms, writes.P99Ms, writes.Errors)

	if *out != "" {
		b, _ := json.MarshalIndent(r, "", "  ")
		if err := os.WriteFile(*out, append(b, '\n'), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
}

func finish(s *opStats, secs float64) {
	s.PerSec = float64(s.Count) / secs
	if len(s.latencies) == 0 {
		return
	}
	slices.Sort(s.latencies)
	pct := func(p float64) float64 {
		i := int(p * float64(len(s.latencies)-1))
		return float64(s.latencies[i].Microseconds()) / 1000
	}
	s.P50Ms, s.P95Ms, s.P99Ms = pct(0.50), pct(0.95), pct(0.99)
}
