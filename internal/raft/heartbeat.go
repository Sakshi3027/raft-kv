package raft

import (
	"context"
	"time"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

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
			go n.sendHeartbeat(peer, term)
		}

		select {
		case <-n.stopCh:
			return
		case <-t.C:
		}
	}
}

func (n *Node) sendHeartbeat(peer string, term uint64) {
	n.mu.Lock()
	req := &raftpb.AppendEntriesRequest{Term: term, LeaderId: n.cfg.ID}
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), n.cfg.HeartbeatInterval)
	defer cancel()
	resp, err := n.trans.AppendEntries(ctx, peer, req)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if resp.Term > n.currentTerm {
		n.becomeFollower(resp.Term)
		n.resetElectionTimer()
	}
}
