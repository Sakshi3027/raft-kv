package raft

import (
	"testing"
	"time"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

// a follower cut off for a while keeps timing out. when it comes back it
// must not drag the term up and knock out the leader that never had a
// problem. (this is what prometheus showed before pre-vote: term 2 -> 18
// and two leader changes after one node restarted)
func TestRejoinDoesNotDisrupt(t *testing.T) {
	c := newCluster(t, 3)
	l := c.checkOneLeader()
	var f string
	for _, id := range allIDs(c) {
		if id != l.ID {
			f = id
			break
		}
	}

	c.disconnect(f)
	time.Sleep(1500 * time.Millisecond) // many election timeouts' worth
	if s := c.node(f).Status(); s.Term != l.Term {
		t.Fatalf("isolated follower bumped its term to %d (leader at %d)", s.Term, l.Term)
	}
	c.reconnect(f)
	time.Sleep(500 * time.Millisecond)

	now := c.checkOneLeader()
	if now.ID != l.ID || now.Term != l.Term {
		t.Fatalf("leader changed from %s/term %d to %s/term %d after a follower rejoined",
			l.ID, l.Term, now.ID, now.Term)
	}
}

func TestPreVoteRules(t *testing.T) {
	n := NewNode(DefaultConfig("n1", []string{"n2", "n3"}), nil)
	n.currentTerm = 3
	pre := func(term uint64) bool {
		return n.HandleRequestVote(&raftpb.RequestVoteRequest{Term: term, CandidateId: "n2", PreVote: true}).VoteGranted
	}

	if !pre(4) {
		t.Fatal("no leader heard, up to date candidate: should grant")
	}
	if n.currentTerm != 3 || n.votedFor != "" {
		t.Fatal("pre-vote must not change term or vote")
	}
	if pre(2) {
		t.Fatal("granted pre-vote for an old term")
	}
	n.lastLeaderContact = time.Now()
	if pre(4) {
		t.Fatal("granted pre-vote while hearing from a live leader")
	}
}
