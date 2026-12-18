package raft

import (
	"context"
	"time"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

// Propose appends cmd to the leader's log. it returns right away, the
// entry isn't committed until a majority has it.
func (n *Node) Propose(cmd []byte) (index, term uint64, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.state != Leader {
		return 0, n.currentTerm, false
	}
	e := &raftpb.LogEntry{Index: n.lastIndex() + 1, Term: n.currentTerm, Command: cmd}
	n.appendInMemory(e)

	n.kickReplicators() // don't wait for the next heartbeat tick
	return e.Index, e.Term, true
}

// replicateTo sends whatever the peer is missing (or nothing, as a heartbeat).
// returns true if the peer answered and still accepts us as leader for term.
func (n *Node) replicateTo(peer string, term uint64) bool {
	n.mu.Lock()
	if n.state != Leader || n.currentTerm != term {
		n.mu.Unlock()
		return false
	}
	next := n.nextIndex[peer]
	if next <= n.snapIndex {
		// what they need is already compacted away
		n.mu.Unlock()
		return n.sendSnapshot(peer, term)
	}
	prev := next - 1
	req := &raftpb.AppendEntriesRequest{
		Group:        n.cfg.Group,
		Term:         term,
		LeaderId:     n.cfg.ID,
		PrevLogIndex: prev,
		PrevLogTerm:  n.termAt(prev),
		Entries:      n.batchFrom(next),
		LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	sent := time.Now() // the lease counts from when we sent, not when they answered
	timeout := n.cfg.HeartbeatInterval
	if len(req.Entries) > 0 && n.cfg.RPCTimeout > timeout {
		// giving up early here means the follower did the write and we
		// never hear about it, so the same batch goes out again and again
		timeout = n.cfg.RPCTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	resp, err := n.trans.AppendEntries(ctx, peer, req)
	if err != nil {
		return false
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if resp.Term > n.currentTerm {
		n.becomeFollower(resp.Term)
		n.resetElectionTimer()
		return false
	}
	if n.state != Leader || n.currentTerm != term {
		return false
	}
	if sent.After(n.peerAck[peer]) {
		n.peerAck[peer] = sent // it answered us as leader for this term
	}

	if resp.Success {
		// responses can come back out of order, never move backwards
		match := prev + uint64(len(req.Entries))
		if match > n.matchIndex[peer] {
			n.matchIndex[peer] = match
		}
		if match+1 > n.nextIndex[peer] {
			n.nextIndex[peer] = match + 1
		}
		n.advanceCommit()
		return true
	}

	// only back up if nobody else already moved nextIndex since we sent
	if n.nextIndex[peer] == next {
		n.nextIndex[peer] = n.backtrack(resp, next)
	}
	return true // log didn't match but it still answered to us as leader
}

// backtrack picks the next index to try after a rejection. instead of one
// entry per round trip it skips a whole term using the follower's hint.
func (n *Node) backtrack(resp *raftpb.AppendEntriesResponse, next uint64) uint64 {
	if resp.ConflictTerm != 0 {
		// if we have that term, resend from just after our last entry of it
		for idx := n.lastIndex(); idx > 0; idx-- {
			if t := n.termAt(idx); t == resp.ConflictTerm {
				return idx + 1
			} else if t < resp.ConflictTerm {
				break
			}
		}
	}
	if resp.ConflictIndex > 0 && resp.ConflictIndex < next {
		return resp.ConflictIndex
	}
	if next > 1 {
		return next - 1
	}
	return 1
}

// advanceCommit moves commitIndex to the highest index stored on a majority.
// only entries from our own term count directly (section 5.4.2, figure 8),
// older ones get committed along with them.
func (n *Node) advanceCommit() {
	for idx := n.lastIndex(); idx > n.commitIndex; idx-- {
		if n.termAt(idx) != n.currentTerm {
			break // everything below is older too
		}
		count := 0
		if n.persistedIndex >= idx && n.isMember(n.cfg.ID) {
			count = 1 // us, but only once it's on our disk
		}
		for _, p := range n.peers() {
			if n.matchIndex[p] >= idx {
				count++
			}
		}
		if count >= n.quorum() {
			n.setCommitIndex(idx)
			return
		}
	}
}

// CommittedTerm returns the term of a committed entry. committed entries
// never change, so this is safe to trust.
func (n *Node) CommittedTerm(index uint64) (uint64, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if index == 0 || index > n.commitIndex {
		return 0, false
	}
	return n.termAt(index), true
}

// batchFrom is entriesFrom capped at MaxBatch, so one slow follower that's
// far behind doesn't get a giant message
func (n *Node) batchFrom(next uint64) []*raftpb.LogEntry {
	entries := n.entriesFrom(next)
	if max := n.cfg.MaxBatch; max > 0 && len(entries) > max {
		entries = entries[:max]
	}
	return entries
}
