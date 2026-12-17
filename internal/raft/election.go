package raft

import (
	"math/rand/v2"
	"time"
)

func (n *Node) randomElectionTimeout() time.Duration {
	lo, hi := n.cfg.ElectionTimeoutMin, n.cfg.ElectionTimeoutMax
	if hi <= lo {
		return lo
	}
	return lo + rand.N(hi-lo)
}

// caller holds n.mu
func (n *Node) resetElectionTimer() {
	n.electionDeadline = time.Now().Add(n.randomElectionTimeout())
}

// runElectionTimer polls instead of using time.Timer so resetting is just
// moving a deadline, no stop/drain dance.
func (n *Node) runElectionTimer() {
	defer n.wg.Done()
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-t.C:
		}

		n.mu.Lock()
		if n.state != Leader && time.Now().After(n.electionDeadline) {
			n.startElection()
		}
		n.mu.Unlock()
	}
}

// caller holds n.mu
func (n *Node) startElection() {
	n.state = Candidate
	n.currentTerm++
	n.votedFor = n.cfg.ID
	n.leaderID = ""
	n.resetElectionTimer()
}
