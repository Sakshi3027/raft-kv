package kv

import (
	"google.golang.org/protobuf/proto"

	"github.com/Sakshi3027/raft-kv/proto/kvpb"
)

// Snapshotter is the bit of raft the FSM needs to hand snapshots back
type Snapshotter interface {
	Snapshot(index uint64, data []byte)
}

// EnableSnapshots makes the FSM snapshot itself every `every` entries
func (f *FSM) EnableSnapshots(s Snapshotter, every uint64) {
	f.snapper, f.snapEvery = s, every
}

// called from the apply loop right after applying index, so the snapshot
// is exactly the state at index
func (f *FSM) maybeSnapshot(index uint64) error {
	if f.snapper == nil || f.snapEvery == 0 || index-f.lastSnap < f.snapEvery {
		return nil
	}
	data, err := f.snapshot()
	if err != nil {
		return err
	}
	f.snapper.Snapshot(index, data)
	f.lastSnap = index
	return nil
}

func (f *FSM) snapshot() ([]byte, error) {
	snap := &kvpb.Snapshot{LastSeq: map[string]uint64{}}
	err := f.store.Each(func(k string, v []byte) error {
		snap.Pairs = append(snap.Pairs, &kvpb.Snapshot_Pair{Key: k, Value: v})
		return nil
	})
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	for id, seq := range f.lastSeq {
		snap.LastSeq[id] = seq
	}
	f.mu.Unlock()
	return proto.Marshal(snap)
}

// restore throws away the current state and loads the snapshot
func (f *FSM) restore(index uint64, data []byte) error {
	snap := &kvpb.Snapshot{}
	if err := proto.Unmarshal(data, snap); err != nil {
		return err
	}
	if err := f.store.Reset(); err != nil {
		return err
	}
	for _, p := range snap.Pairs {
		if ValidKey(p.Key) != nil {
			continue // same rule as apply, see fsm.go
		}
		if err := f.store.Put(p.Key, p.Value); err != nil {
			return err
		}
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastSeq = map[string]uint64{}
	for id, seq := range snap.LastSeq {
		f.lastSeq[id] = seq
	}
	f.lastApplied = index
	f.lastSnap = index
	// anyone waiting on an index the snapshot covers is done. we don't
	// know the terms anymore, 0 tells them that.
	for idx, chs := range f.waiters {
		if idx <= index {
			for _, ch := range chs {
				ch <- 0
			}
			delete(f.waiters, idx)
		}
	}
	return nil
}
