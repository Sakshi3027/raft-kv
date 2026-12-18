package fault

import (
	"context"
	"testing"
	"time"

	"github.com/Sakshi3027/raft-kv/client"
)

func TestHarnessKillRestart(t *testing.T) {
	c := NewCluster(t, 3)
	cl := client.New(c.ClientAddrs())
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := cl.Put(ctx, "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	l, err := c.Leader(3 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c.Kill(l)
	if err := cl.Put(ctx, "b", []byte("2")); err != nil {
		t.Fatalf("write with leader dead: %v", err)
	}
	c.Restart(l)
	if _, err := c.Leader(3 * time.Second); err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{"a": "1", "b": "2"} {
		v, _, err := cl.Get(ctx, k)
		if err != nil || string(v) != want {
			t.Fatalf("%s = %q, %v", k, v, err)
		}
	}
	c.CheckOneLeaderPerTerm()
}
