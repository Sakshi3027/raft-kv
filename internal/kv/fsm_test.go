package kv

import (
	"context"
	"testing"
	"time"

	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/proto/kvpb"
)

func msg(t *testing.T, index uint64, c *kvpb.Command) raft.ApplyMsg {
	t.Helper()
	b, err := EncodeCommand(c)
	if err != nil {
		t.Fatal(err)
	}
	return raft.ApplyMsg{Index: index, Term: 1, Command: b}
}

func TestFSMApplyAndDedup(t *testing.T) {
	s, _ := Open("")
	defer s.Close()
	f := NewFSM(s)

	ch := make(chan raft.ApplyMsg, 10)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go f.Run(ctx, ch)

	ch <- msg(t, 1, &kvpb.Command{Op: kvpb.Command_PUT, Key: "a", Value: []byte("1"), ClientId: "c", Seq: 1})
	ch <- msg(t, 2, &kvpb.Command{Op: kvpb.Command_PUT, Key: "a", Value: []byte("2"), ClientId: "c", Seq: 2})
	// retry of seq 1 landing later in the log, must not undo seq 2
	ch <- msg(t, 3, &kvpb.Command{Op: kvpb.Command_PUT, Key: "a", Value: []byte("1"), ClientId: "c", Seq: 1})
	ch <- msg(t, 4, &kvpb.Command{Op: kvpb.Command_PUT, Key: "b", Value: []byte("x")})
	ch <- msg(t, 5, &kvpb.Command{Op: kvpb.Command_DELETE, Key: "b"})

	wctx, wcancel := context.WithTimeout(ctx, time.Second)
	defer wcancel()
	term, err := f.WaitApplied(wctx, 5)
	if err != nil {
		t.Fatal(err)
	}
	if term != 1 && term != 0 {
		t.Fatalf("term = %d", term)
	}

	if v, _, _ := s.Get("a"); string(v) != "2" {
		t.Fatalf("a = %q, duplicate seq got applied", v)
	}
	if _, found, _ := s.Get("b"); found {
		t.Fatal("b should be deleted")
	}
}

func TestWaitAppliedTimeout(t *testing.T) {
	s, _ := Open("")
	defer s.Close()
	f := NewFSM(s)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := f.WaitApplied(ctx, 1); err == nil {
		t.Fatal("expected timeout")
	}
}
