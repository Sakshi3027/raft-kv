package shard

import (
	"fmt"
	"testing"
)

func TestSpread(t *testing.T) {
	const n, keys = 8, 80000
	count := make([]int, n)
	for i := 0; i < keys; i++ {
		g := For(fmt.Sprintf("user:%d", i), n)
		if g < 0 || g >= n {
			t.Fatalf("group %d out of range", g)
		}
		count[g]++
	}
	for g, c := range count {
		if c < keys/n*9/10 || c > keys/n*11/10 {
			t.Fatalf("group %d got %d of %d keys, too uneven: %v", g, c, keys, count)
		}
	}
	if For("anything", 1) != 0 || For("anything", 0) != 0 {
		t.Fatal("one group should always be group 0")
	}
}

func TestPlace(t *testing.T) {
	ids := []string{"n3", "n1", "n6", "n2", "n5", "n4"}
	hosted := map[string]int{}
	for g := 0; g < 6; g++ {
		ms := Place(ids, g, 3)
		if len(ms) != 3 {
			t.Fatalf("group %d on %v, want 3 nodes", g, ms)
		}
		seen := map[string]bool{}
		for _, m := range ms {
			if seen[m] {
				t.Fatalf("group %d placed twice on %s", g, m)
			}
			seen[m] = true
			hosted[m]++
		}
	}
	for _, id := range ids {
		if hosted[id] != 3 {
			t.Fatalf("uneven placement: %v", hosted)
		}
	}
	if got := Place(ids, 2, 0); len(got) != 6 {
		t.Fatalf("replicas 0 should mean everywhere, got %v", got)
	}
}
