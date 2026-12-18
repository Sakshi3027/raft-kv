package raft

import "github.com/Sakshi3027/raft-kv/proto/raftpb"

// all log access goes through these so snapshots (which shift indexes)
// only have to change this file. caller holds n.mu for all of them.

func (n *Node) lastIndex() uint64 {
	if len(n.log) == 0 {
		return 0
	}
	return n.log[len(n.log)-1].Index
}

func (n *Node) entryAt(index uint64) *raftpb.LogEntry {
	if index == 0 || index > n.lastIndex() {
		return nil
	}
	return n.log[index-1]
}

// termAt returns 0 for index 0 or anything past the end
func (n *Node) termAt(index uint64) uint64 {
	if e := n.entryAt(index); e != nil {
		return e.Term
	}
	return 0
}

// entriesFrom returns a copy of the log starting at index
func (n *Node) entriesFrom(index uint64) []*raftpb.LogEntry {
	if index == 0 || index > n.lastIndex() {
		return nil
	}
	out := make([]*raftpb.LogEntry, len(n.log)-int(index-1))
	copy(out, n.log[index-1:])
	return out
}

// truncateFrom drops index and everything after it
func (n *Node) truncateFrom(index uint64) {
	if index == 0 || index > n.lastIndex() {
		return
	}
	n.log = n.log[:index-1]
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
