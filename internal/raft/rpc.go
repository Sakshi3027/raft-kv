package raft

import "github.com/Sakshi3027/raft-kv/proto/raftpb"

// HandleRequestVote is called when another node asks for our vote.
func (n *Node) HandleRequestVote(req *raftpb.RequestVoteRequest) *raftpb.RequestVoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	// newer term always wins, even if we end up not voting
	if req.Term > n.currentTerm {
		n.becomeFollower(req.Term)
	}

	resp := &raftpb.RequestVoteResponse{Term: n.currentTerm}
	if req.Term < n.currentTerm {
		return resp
	}

	alreadyVoted := n.votedFor != "" && n.votedFor != req.CandidateId
	if alreadyVoted || !n.candidateLogUpToDate(req.LastLogTerm, req.LastLogIndex) {
		return resp
	}

	n.votedFor = req.CandidateId
	// only reset on a granted vote, otherwise a node with a stale log
	// could keep everyone from timing out (section 5.2)
	n.resetElectionTimer()
	resp.VoteGranted = true
	return resp
}

// section 5.4.1: compare last terms first, then lengths
func (n *Node) candidateLogUpToDate(lastTerm, lastIndex uint64) bool {
	myIndex, myTerm := n.lastLogIndexAndTerm()
	if lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIndex >= myIndex
}
