package kv

import (
	"context"
	"fmt"
	"sync"

	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/proto/kvpb"
)

// FSM applies committed raft entries to the store, one at a time, in order.
type FSM struct {
	store *Store

	mu          sync.Mutex
	lastApplied uint64
	lastSeq     map[string]uint64        // client id -> highest seq applied
	waiters     map[uint64][]chan uint64 // index -> who's waiting, gets the term

	// only touched by the apply loop
	snapper   Snapshotter
	snapEvery uint64
	lastSnap  uint64
}

func NewFSM(store *Store) *FSM {
	return &FSM{
		store:   store,
		lastSeq: map[string]uint64{},
		waiters: map[uint64][]chan uint64{},
	}
}

func (f *FSM) Store() *Store { return f.store }

// Run reads from raft's apply channel until ctx is done.
func (f *FSM) Run(ctx context.Context, applyCh <-chan raft.ApplyMsg) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case m := <-applyCh:
			if err := f.apply(m); err != nil {
				return fmt.Errorf("apply index %d: %w", m.Index, err)
			}
		}
	}
}

func (f *FSM) apply(m raft.ApplyMsg) error {
	if m.Snapshot != nil {
		if m.Index <= f.LastApplied() {
			return nil
		}
		return f.restore(m.Index, m.Snapshot)
	}
	if m.Index <= f.LastApplied() {
		return nil // already covered by a snapshot we loaded
	}

	if len(m.Command) > 0 {
		cmd, err := DecodeCommand(m.Command)
		if err != nil {
			return err
		}
		// a key the store can't hold must never get this far (the server
		// checks), but if one is in the log anyway, failing here would stop
		// every node on the same entry after every restart. every node skips
		// it the same way instead, so the replicas still agree.
		skip := ValidKey(cmd.Key) != nil
		if !f.isDuplicate(cmd) && !skip {
			switch cmd.Op {
			case kvpb.Command_PUT:
				err = f.store.Put(cmd.Key, cmd.Value)
			case kvpb.Command_DELETE:
				err = f.store.Delete(cmd.Key)
			}
			if err != nil {
				return err
			}
		}
	}

	f.mu.Lock()
	f.lastApplied = m.Index
	for _, ch := range f.waiters[m.Index] {
		ch <- m.Term
	}
	delete(f.waiters, m.Index)
	f.mu.Unlock()
	return f.maybeSnapshot(m.Index)
}

// a client retrying after a timeout can get the same command into the log
// twice, only the first one should take effect. seq 0 means "don't care".
func (f *FSM) isDuplicate(cmd *kvpb.Command) bool {
	if cmd.ClientId == "" || cmd.Seq == 0 {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if cmd.Seq <= f.lastSeq[cmd.ClientId] {
		return true
	}
	f.lastSeq[cmd.ClientId] = cmd.Seq
	return false
}

// WaitApplied blocks until index has been applied and returns the term of
// the entry that ended up there. the caller compares it to the term it got
// from Propose: if they differ, a different leader's entry won that slot.
// term is 0 if index was already applied before we started waiting, or it
// got covered by a snapshot.
func (f *FSM) WaitApplied(ctx context.Context, index uint64) (uint64, error) {
	f.mu.Lock()
	if f.lastApplied >= index {
		f.mu.Unlock()
		return 0, nil
	}
	ch := make(chan uint64, 1)
	f.waiters[index] = append(f.waiters[index], ch)
	f.mu.Unlock()

	select {
	case term := <-ch:
		return term, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (f *FSM) LastApplied() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastApplied
}
