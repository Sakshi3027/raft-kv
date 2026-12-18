package raft

import "github.com/Sakshi3027/raft-kv/proto/raftpb"

// all log access goes through these. once there's a snapshot the in-memory
// log only holds entries after snapIndex, so log[i] has index snapIndex+i+1.
// caller holds n.mu for all of them.

func (n *Node) lastIndex() uint64 {
	return n.snapIndex + uint64(len(n.log))
}

// entryAt returns nil for anything not in the in-memory log, including
// entries already folded into the snapshot
func (n *Node) entryAt(index uint64) *raftpb.LogEntry {
	if index <= n.snapIndex || index > n.lastIndex() {
		return nil
	}
	return n.log[index-n.snapIndex-1]
}

// termAt returns 0 for index 0 or anything past the end
func (n *Node) termAt(index uint64) uint64 {
	if index == n.snapIndex {
		return n.snapTerm
	}
	if e := n.entryAt(index); e != nil {
		return e.Term
	}
	return 0
}

// entriesFrom returns a copy of the log starting at index. nil if index is
// inside the snapshot, the caller has to send the snapshot instead.
func (n *Node) entriesFrom(index uint64) []*raftpb.LogEntry {
	if index <= n.snapIndex || index > n.lastIndex() {
		return nil
	}
	start := index - n.snapIndex - 1
	out := make([]*raftpb.LogEntry, uint64(len(n.log))-start)
	copy(out, n.log[start:])
	return out
}

// truncateFrom drops index and everything after it
func (n *Node) truncateFrom(index uint64) {
	if index <= n.snapIndex || index > n.lastIndex() {
		return
	}
	n.log = n.log[:index-n.snapIndex-1]
	if n.cfg.Storage != nil {
		must("truncate log", n.cfg.Storage.TruncateLog(index))
	}
}

// appendEntries is on disk before it returns, so acking after it is safe
func (n *Node) appendEntries(entries ...*raftpb.LogEntry) {
	if n.cfg.Storage != nil {
		must("append log", n.cfg.Storage.AppendLog(entries))
	}
	n.log = append(n.log, entries...)
}

// compactTo drops everything up to and including index from memory.
// the snapshot has to be saved before calling this.
func (n *Node) compactTo(index, term uint64) {
	if index >= n.lastIndex() {
		n.log = nil
	} else if index > n.snapIndex {
		keep := n.log[index-n.snapIndex:]
		n.log = append([]*raftpb.LogEntry(nil), keep...) // let the old array go
	}
	n.snapIndex, n.snapTerm = index, term
}
