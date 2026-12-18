package raft

import "time"

// runReplicator is one goroutine per follower while we're leader. it wakes
// up on a heartbeat tick or when Propose kicks it, and sends everything the
// follower is missing in one AppendEntries. with one request in flight per
// follower, entries that pile up while it's waiting go out together, so
// under load each round trip carries a batch instead of a single entry.
func (n *Node) runReplicator(peer string, term uint64, kick <-chan struct{}) {
	defer n.wg.Done()
	t := time.NewTicker(n.cfg.HeartbeatInterval)
	defer t.Stop()

	for {
		n.mu.Lock()
		stillLeader := n.state == Leader && n.currentTerm == term
		member := n.isMember(peer)
		if stillLeader && !member {
			delete(n.kicks, peer) // removed from the cluster
		}
		n.mu.Unlock()
		if !stillLeader || !member {
			return
		}

		ok := n.replicateTo(peer, term)

		// more entries showed up while that request was out, send them now
		if ok && n.hasMoreFor(peer, term) {
			continue
		}
		select {
		case <-n.stopCh:
			return
		case <-t.C:
		case <-kick:
		}
	}
}

func (n *Node) hasMoreFor(peer string, term uint64) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.state == Leader && n.currentTerm == term && n.nextIndex[peer] <= n.lastIndex()
}

// caller holds n.mu. wakes every replicator without blocking.
func (n *Node) kickReplicators() {
	for _, ch := range n.kicks {
		select {
		case ch <- struct{}{}:
		default: // already has a pending kick
		}
	}
}
