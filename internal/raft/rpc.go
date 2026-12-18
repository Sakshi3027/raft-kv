package raft

import (
	"time"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

// HandleRequestVote is called when another node asks for our vote.
func (n *Node) HandleRequestVote(req *raftpb.RequestVoteRequest) *raftpb.RequestVoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	if req.PreVote {
		return n.handlePreVote(req) // changes nothing on our side
	}

	// if we heard from a live leader less than an election timeout ago, this
	// candidate is out of date or cut off. ignore it completely, don't even
	// take its term (raft thesis 4.2.3). leader leases depend on this: a
	// leader knows nobody will vote someone else in while its lease is good.
	if req.Term > n.currentTerm && n.hearsFromLeader() {
		return &raftpb.RequestVoteResponse{Term: n.currentTerm}
	}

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
	n.persistState()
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

// HandleAppendEntries is the follower side of replication (and heartbeats,
// which are just AppendEntries with no entries).
func (n *Node) HandleAppendEntries(req *raftpb.AppendEntriesRequest) *raftpb.AppendEntriesResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term > n.currentTerm {
		n.becomeFollower(req.Term)
	}
	resp := &raftpb.AppendEntriesResponse{Term: n.currentTerm}
	if req.Term < n.currentTerm {
		return resp
	}
	// the code below trusts each entry's index and term. a request that
	// doesn't line up would leave holes or reordered terms in the log, so
	// it gets refused before it touches anything (found by FuzzAppendEntries)
	if !wellFormed(req) {
		return resp
	}

	// valid leader for this term. if we were a candidate we lost.
	n.becomeFollower(req.Term)
	n.leaderID = req.LeaderId
	n.lastLeaderContact = time.Now()
	n.resetElectionTimer()

	// our log has to contain prevLogIndex with the same term, otherwise
	// tell the leader where to back up to
	if req.PrevLogIndex > n.lastIndex() {
		resp.ConflictIndex = n.lastIndex() + 1
		return resp
	}
	if req.PrevLogIndex > 0 && n.termAt(req.PrevLogIndex) != req.PrevLogTerm {
		ct := n.termAt(req.PrevLogIndex)
		first := req.PrevLogIndex
		for first > 1 && n.termAt(first-1) == ct {
			first--
		}
		resp.ConflictTerm = ct
		resp.ConflictIndex = first
		return resp
	}

	// skip entries we already have, cut off at the first conflict. can't
	// just truncate blindly, an old delayed request would erase newer entries.
	for i, e := range req.Entries {
		if e.Index > n.lastIndex() {
			n.appendEntries(req.Entries[i:]...)
			break
		}
		if n.termAt(e.Index) != e.Term {
			if e.Index <= n.commitIndex {
				// a correct leader always has every committed entry
				// (leader completeness), so this one is broken. dropping a
				// committed entry would lose data, refuse instead.
				return resp
			}
			n.truncateFrom(e.Index)
			n.appendEntries(req.Entries[i:]...)
			break
		}
	}

	if req.LeaderCommit > n.commitIndex {
		lastNew := req.PrevLogIndex + uint64(len(req.Entries))
		n.setCommitIndex(min(req.LeaderCommit, lastNew))
	}

	resp.Success = true
	return resp
}

// caller holds n.mu
func (n *Node) hearsFromLeader() bool {
	return n.state == Leader || time.Since(n.lastLeaderContact) < n.cfg.ElectionTimeoutMin
}

// wellFormed: entries follow prevLogIndex one by one, terms never go down
// and never pass the leader's own term
func wellFormed(req *raftpb.AppendEntriesRequest) bool {
	prevTerm := req.PrevLogTerm
	for i, e := range req.Entries {
		if e.Index != req.PrevLogIndex+1+uint64(i) || e.Term < prevTerm || e.Term > req.Term {
			return false
		}
		prevTerm = e.Term
	}
	return true
}
