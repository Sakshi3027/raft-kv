package raft

import "github.com/Sakshi3027/raft-kv/proto/raftpb"

// ApplyMsg is a committed entry handed to the state machine. if Snapshot
// is set it's a whole snapshot instead, and the state machine should
// replace its state with it.
type ApplyMsg struct {
	Index    uint64
	Term     uint64
	Command  []byte
	Snapshot []byte
}

// ApplyCh delivers committed entries in log order. it has to be drained,
// otherwise the applier blocks (raft itself keeps going).
func (n *Node) ApplyCh() <-chan ApplyMsg {
	return n.applyCh
}

// caller holds n.mu
func (n *Node) setCommitIndex(idx uint64) {
	if idx > n.commitIndex {
		n.commitIndex = idx
		n.applyCond.Broadcast()
	}
}

// runApplier waits for commitIndex to move past lastApplied and sends the
// new entries out. sending happens without the lock so a slow consumer
// can't stall elections or replication.
func (n *Node) runApplier() {
	defer n.wg.Done()
	for {
		n.mu.Lock()
		for n.pendingSnap == nil && n.lastApplied >= n.commitIndex && !n.stopped {
			n.applyCond.Wait()
		}
		if n.stopped {
			n.mu.Unlock()
			return
		}
		if n.pendingSnap != nil {
			m := ApplyMsg{Index: n.snapIndex, Term: n.snapTerm, Snapshot: n.pendingSnap}
			n.pendingSnap = nil
			n.mu.Unlock()
			select {
			case n.applyCh <- m:
			case <-n.stopCh:
				return
			}
			continue
		}
		var batch []ApplyMsg
		for idx := n.lastApplied + 1; idx <= n.commitIndex; idx++ {
			e := n.entryAt(idx)
			m := ApplyMsg{Index: e.Index, Term: e.Term, Command: e.Command}
			if e.Type == raftpb.EntryType_CONFIG {
				m.Command = nil // raft's business, the state machine just skips the index
			}
			batch = append(batch, m)
		}
		n.lastApplied = n.commitIndex
		n.mu.Unlock()

		for _, m := range batch {
			select {
			case n.applyCh <- m:
			case <-n.stopCh:
				return
			}
		}
	}
}
