package raft

import (
	"context"
	"time"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

// Pre-vote (raft thesis 9.6). before bumping its term a node asks "would
// you vote for me?". peers that heard from a leader recently say no. without
// this, a node that was cut off times out over and over, comes back with a
// huge term and knocks out a perfectly healthy leader.

// caller holds n.mu
func (n *Node) startPreVote() {
	n.resetElectionTimer()
	if n.quorum() <= 1 {
		n.startElection()
		return
	}

	term := n.currentTerm
	lastIndex, lastTerm := n.lastLogIndexAndTerm()
	req := &raftpb.RequestVoteRequest{
		Term:         term + 1, // the term we'd run in
		CandidateId:  n.cfg.ID,
		LastLogIndex: lastIndex,
		LastLogTerm:  lastTerm,
		PreVote:      true,
	}
	n.preVoteRound++
	round := n.preVoteRound
	votes := 1

	for _, peer := range n.cfg.Peers {
		go func(peer string) {
			ctx, cancel := context.WithTimeout(context.Background(), n.cfg.ElectionTimeoutMin)
			defer cancel()
			resp, err := n.trans.RequestVote(ctx, peer, req)
			if err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()
			if n.preVoteRound != round || n.state != Follower || n.currentTerm != term {
				return // a newer round started, or things moved on
			}
			if resp.Term > n.currentTerm {
				n.becomeFollower(resp.Term)
				return
			}
			if resp.VoteGranted {
				votes++
				if votes >= n.quorum() {
					n.preVoteRound++ // so the other replies don't start a second election
					n.startElection()
				}
			}
		}(peer)
	}
}

// caller holds n.mu
func (n *Node) handlePreVote(req *raftpb.RequestVoteRequest) *raftpb.RequestVoteResponse {
	resp := &raftpb.RequestVoteResponse{Term: n.currentTerm}
	if req.Term < n.currentTerm {
		return resp
	}
	// we have a leader that's alive, no reason to replace it
	if n.state == Leader || time.Since(n.lastLeaderContact) < n.cfg.ElectionTimeoutMin {
		return resp
	}
	resp.VoteGranted = n.candidateLogUpToDate(req.LastLogTerm, req.LastLogIndex)
	return resp
}
