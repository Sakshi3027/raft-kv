package raft

// Snapshot is called by the state machine once it has applied index and
// serialized itself into data. everything up to index can go from the log.
func (n *Node) Snapshot(index uint64, data []byte) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if index <= n.snapIndex || index > n.lastApplied {
		return
	}
	term := n.termAt(index)
	if n.cfg.Storage != nil {
		// snapshot first, then delete the log. a crash in between just
		// leaves some extra entries that load() skips.
		must("save snapshot", n.cfg.Storage.SaveSnapshot(index, term, data))
		must("compact log", n.cfg.Storage.CompactLog(index))
	}
	n.compactTo(index, term)
	n.snapData = data
}
