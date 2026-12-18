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
