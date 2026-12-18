package kv

import (
	"bytes"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/proto/kvpb"
)

// FuzzApply runs any committed entry through the state machine. once an
// entry is in the log every node applies it, and if applying fails the node
// stops, restarts, replays the log and hits the same entry again. so for
// anything a client could have gotten into the log, apply must not fail.
//
//	go test -run=^$ -fuzz=FuzzApply -fuzztime=60s ./internal/kv
func FuzzApply(f *testing.F) {
	for _, c := range []*kvpb.Command{
		{Op: kvpb.Command_PUT, Key: "a", Value: []byte("1")},
		{Op: kvpb.Command_DELETE, Key: "a"},
		{Op: kvpb.Command_PUT, Key: "b", Value: nil, ClientId: "c1", Seq: 3},
	} {
		b, _ := EncodeCommand(c)
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		cmd, err := DecodeCommand(b)
		if err != nil {
			return // can't be in the log, the server only proposes what it encoded
		}
		// what the server would actually propose for this request
		b, err = EncodeCommand(cmd)
		if err != nil {
			t.Fatal(err)
		}
		store, err := Open("")
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		fsm := NewFSM(store)
		if err := fsm.apply(raft.ApplyMsg{Index: 1, Term: 1, Command: b}); err != nil {
			t.Fatalf("apply failed, every node would crash on this entry forever: %v (command %v)", err, cmd)
		}
	})
}

// FuzzRestore: a snapshot that decodes has to restore, and restoring what we
// snapshotted gives back the same state
//
//	go test -run=^$ -fuzz=FuzzRestore -fuzztime=60s ./internal/kv
func FuzzRestore(f *testing.F) {
	snap, _ := proto.Marshal(&kvpb.Snapshot{
		Pairs:   []*kvpb.Snapshot_Pair{{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("2")}},
		LastSeq: map[string]uint64{"c1": 4},
	})
	f.Add(snap)
	f.Fuzz(func(t *testing.T, b []byte) {
		if proto.Unmarshal(b, &kvpb.Snapshot{}) != nil {
			return
		}
		store, err := Open("")
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		fsm := NewFSM(store)
		if err := fsm.restore(5, b); err != nil {
			// a node that can't restore a snapshot it was sent stops, and
			// gets sent the same snapshot again after it restarts
			t.Fatalf("restore failed: %v", err)
		}
		again, err := fsm.snapshot()
		if err != nil {
			t.Fatal(err)
		}
		store2, _ := Open("")
		defer store2.Close()
		fsm2 := NewFSM(store2)
		if err := fsm2.restore(5, again); err != nil {
			t.Fatalf("can't restore our own snapshot: %v", err)
		}
		third, _ := fsm2.snapshot()
		if !bytes.Equal(normalize(t, again), normalize(t, third)) {
			t.Fatal("snapshot -> restore -> snapshot changed the state")
		}
	})
}

// normalize sorts nothing, Each walks keys in order, so equal state gives
// equal pairs. LastSeq is a map, marshal it deterministically.
func normalize(t *testing.T, b []byte) []byte {
	s := &kvpb.Snapshot{}
	if err := proto.Unmarshal(b, s); err != nil {
		t.Fatal(err)
	}
	out, _ := proto.MarshalOptions{Deterministic: true}.Marshal(s)
	return out
}
