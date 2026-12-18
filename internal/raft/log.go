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
	n.persistedIndex = min(n.persistedIndex, index-1)
	n.diskWrite(true, func(s Storage) { must("truncate log", s.TruncateLog(index)) })
	if index <= n.configIndex {
		n.recomputeMembers() // the config entry we were using is gone
	}
}

// appendEntries is on disk before it returns, so acking after it is safe
func (n *Node) appendEntries(entries ...*raftpb.LogEntry) {
	n.flushLog() // anything still in memory goes first, no gaps on disk
	n.diskWrite(false, func(s Storage) { must("append log", s.AppendLog(entries)) })
	n.log = append(n.log, entries...)
	n.persistedIndex = n.lastIndex()
	n.checkConfig(entries)
}

// appendInMemory is the leader's fast path: the entry goes out to followers
// right away and the persister writes it to disk in a batch with whatever
// else arrived (raft thesis 10.2.1). the leader only counts itself toward a
// majority once its own copy is on disk.
func (n *Node) appendInMemory(entries ...*raftpb.LogEntry) {
	n.log = append(n.log, entries...)
	n.checkConfig(entries)
	select {
	case n.persistKick <- struct{}{}:
	default:
	}
}

// flushLog writes every entry that's only in memory, in one synced write.
// caller holds n.mu, so this one blocks everything. the persister is the
// normal path, this is for when we can't wait (stepping down, appends).
func (n *Node) flushLog() {
	if n.persistedIndex >= n.lastIndex() {
		return
	}
	entries := n.entriesFrom(n.persistedIndex + 1)
	n.diskWrite(false, func(s Storage) { must("append log", s.AppendLog(entries)) })
	n.persistedIndex = n.lastIndex()
}

// diskWrite runs a log write under diskMu. lock order is always n.mu then
// diskMu, the persister takes diskMu without n.mu. invalidate=true means the
// in-memory log is changing in a way that makes any batch the persister is
// about to write stale, so it bumps diskEpoch and the persister drops it.
func (n *Node) diskWrite(invalidate bool, fn func(Storage)) {
	n.diskMu.Lock()
	defer n.diskMu.Unlock()
	if invalidate {
		n.diskEpoch.Add(1)
	}
	if n.cfg.Storage != nil {
		fn(n.cfg.Storage)
	}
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
	n.persistedIndex = max(n.persistedIndex, index)
}

func (n *Node) checkConfig(entries []*raftpb.LogEntry) {
	for _, e := range entries {
		if e.Type == raftpb.EntryType_CONFIG {
			n.recomputeMembers()
			return
		}
	}
}
