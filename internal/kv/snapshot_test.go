package kv

import (
	"testing"

	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/proto/kvpb"
)

type fakeSnapper struct {
	index uint64
	data  []byte
}

func (f *fakeSnapper) Snapshot(index uint64, data []byte) { f.index, f.data = index, data }

func TestSnapshotRestore(t *testing.T) {
	s, _ := Open("")
	defer s.Close()
	f := NewFSM(s)
	snap := &fakeSnapper{}
	f.EnableSnapshots(snap, 3)

	f.apply(msg(t, 1, &kvpb.Command{Op: kvpb.Command_PUT, Key: "a", Value: []byte("1"), ClientId: "c", Seq: 1}))
	f.apply(msg(t, 2, &kvpb.Command{Op: kvpb.Command_PUT, Key: "b", Value: []byte("2")}))
	f.apply(msg(t, 3, &kvpb.Command{Op: kvpb.Command_PUT, Key: "c", Value: []byte("3")}))
	if snap.index != 3 {
		t.Fatalf("expected a snapshot at 3, got %d", snap.index)
	}

	// load it into a different fsm that has junk in it
	s2, _ := Open("")
	defer s2.Close()
	s2.Put("junk", []byte("x"))
	f2 := NewFSM(s2)
	if err := f2.apply(raft.ApplyMsg{Index: 3, Term: 1, Snapshot: snap.data}); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := s2.Get("junk"); found {
		t.Fatal("restore should wipe old state")
	}
	for k, want := range map[string]string{"a": "1", "b": "2", "c": "3"} {
		if v, _, _ := s2.Get(k); string(v) != want {
			t.Fatalf("%s = %q after restore", k, v)
		}
	}
	if f2.LastApplied() != 3 {
		t.Fatalf("lastApplied = %d", f2.LastApplied())
	}

	// dedup table came along: replaying client c seq 1 is a no-op
	f2.apply(msg(t, 4, &kvpb.Command{Op: kvpb.Command_PUT, Key: "a", Value: []byte("old"), ClientId: "c", Seq: 1}))
	if v, _, _ := s2.Get("a"); string(v) != "1" {
		t.Fatalf("duplicate applied after restore, a = %q", v)
	}
	// entries the snapshot already covers get skipped
	f2.apply(msg(t, 2, &kvpb.Command{Op: kvpb.Command_PUT, Key: "b", Value: []byte("stale")}))
	if v, _, _ := s2.Get("b"); string(v) != "2" {
		t.Fatalf("stale entry applied, b = %q", v)
	}
}
