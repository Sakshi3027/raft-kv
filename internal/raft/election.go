package raft

import (
	"context"
	"math/rand/v2"
	"time"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

func (n *Node) randomElectionTimeout() time.Duration {
	lo, hi := n.cfg.ElectionTimeoutMin, n.cfg.ElectionTimeoutMax
	if hi <= lo {
		return lo
	}
	if n.cfg.Rand != nil { // caller holds n.mu, so this is safe to share
		return lo + time.Duration(n.cfg.Rand.Int64N(int64(hi-lo)))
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
		if time.Now().After(n.electionDeadline) && !n.isMember(n.cfg.ID) {
			n.resetElectionTimer() // removed, or joining and not added yet
		} else if time.Now().After(n.electionDeadline) {
			switch n.state {
			case Follower:
				n.startPreVote()
			case Candidate:
				n.startElection() // split vote last round, we already know we can win
			}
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
	n.persistState()
	n.resetElectionTimer()

	term := n.currentTerm
	lastIndex, lastTerm := n.lastLogIndexAndTerm()
	req := &raftpb.RequestVoteRequest{
		Group:        n.cfg.Group,
		Term:         term,
		CandidateId:  n.cfg.ID,
		LastLogIndex: lastIndex,
		LastLogTerm:  lastTerm,
	}

	votes := 1 // voted for ourselves
	if votes >= n.quorum() {
		n.becomeLeader() // single node cluster
		return
	}

	for _, peer := range n.peers() {
		go func(peer string) {
			ctx, cancel := context.WithTimeout(context.Background(), n.cfg.ElectionTimeoutMin)
			defer cancel()
			resp, err := n.trans.RequestVote(ctx, peer, req)
			if err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()
			// we may have moved on (won, lost, or started another election)
			if n.state != Candidate || n.currentTerm != term {
				return
			}
			if resp.Term > n.currentTerm {
				n.becomeFollower(resp.Term)
				return
			}
			if resp.VoteGranted {
				votes++
				if votes >= n.quorum() {
					n.becomeLeader()
				}
			}
		}(peer)
	}
}

// caller holds n.mu
func (n *Node) becomeLeader() {
	n.state = Leader
	n.leaderID = n.cfg.ID

	// start optimistic, back up on rejections
	n.nextIndex = make(map[string]uint64, len(n.peers()))
	n.matchIndex = make(map[string]uint64, len(n.peers()))
	n.peerAck = map[string]time.Time{} // no lease until a majority answers us
	for _, p := range n.peers() {
		n.nextIndex[p] = n.lastIndex() + 1
	}

	// empty entry for our term. we can't know what's committed from earlier
	// terms until something from our own term commits (section 8)
	n.appendEntries(&raftpb.LogEntry{Index: n.lastIndex() + 1, Term: n.currentTerm})
	n.advanceCommit()
	if n.stopped {
		return
	}
	n.kicks = make(map[string]chan struct{}, len(n.peers()))
	for _, p := range n.peers() {
		kick := make(chan struct{}, 1)
		n.kicks[p] = kick
		n.wg.Add(1)
		go n.runReplicator(p, n.currentTerm, kick)
	}
}
