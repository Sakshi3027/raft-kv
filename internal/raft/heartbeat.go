package raft

import "time"

// runHeartbeats keeps followers from starting elections while we're leader
// for this term. exits as soon as we step down.
func (n *Node) runHeartbeats(term uint64) {
	defer n.wg.Done()
	t := time.NewTicker(n.cfg.HeartbeatInterval)
	defer t.Stop()

	for {
		n.mu.Lock()
		stillLeader := n.state == Leader && n.currentTerm == term
		n.mu.Unlock()
		if !stillLeader {
			return
		}

		for _, peer := range n.cfg.Peers {
			go n.replicateTo(peer, term)
		}

		select {
		case <-n.stopCh:
			return
		case <-t.C:
		}
	}
}
