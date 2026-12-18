package raft

import (
	"context"
	"errors"
	"time"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

var ErrNotLeader = errors.New("not the leader")

// ReadIndex is how reads stay linearizable without going through the log.
// it returns the current commit index after checking with a majority that
// we're still the leader. once the state machine has applied that index, a
// read sees every write that was acked before ReadIndex was called.
func (n *Node) ReadIndex(ctx context.Context) (uint64, error) {
	// a fresh leader has to commit its no-op first, before that its
	// commitIndex might be behind what the old leader acked
	for {
		n.mu.Lock()
		if n.state != Leader {
			n.mu.Unlock()
			return 0, ErrNotLeader
		}
		if n.termAt(n.commitIndex) == n.currentTerm {
			break
		}
		n.mu.Unlock()
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
	readIndex := n.commitIndex
	if n.hasLease() {
		n.mu.Unlock()
		return readIndex, nil // a majority vouched for us recently enough, see lease.go
	}
	term := n.currentTerm
	// config can change once we let go of the lock, so take a copy
	peers, quorum := n.peers(), n.quorum()
	got := 0
	if n.isMember(n.cfg.ID) {
		got = 1
	}
	n.mu.Unlock()

	// a partitioned old leader would still think it's leader, so ask around
	acks := make(chan bool, len(peers))
	for _, peer := range peers {
		go func(peer string) { acks <- n.replicateTo(peer, term) }(peer)
	}
	for range peers {
		if got >= quorum {
			break
		}
		select {
		case ok := <-acks:
			if ok {
				got++
			}
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	if got < quorum {
		return 0, ErrNotLeader
	}
	return readIndex, nil
}

var ErrNoLeader = errors.New("no known leader")

// HandleReadIndex runs ReadIndex for a follower that asked
func (n *Node) HandleReadIndex(ctx context.Context, _ *raftpb.ReadIndexRequest) *raftpb.ReadIndexResponse {
	idx, err := n.ReadIndex(ctx)
	if err != nil {
		return &raftpb.ReadIndexResponse{}
	}
	return &raftpb.ReadIndexResponse{Ok: true, Index: idx}
}

// FollowerReadIndex works on any node. the leader runs ReadIndex itself, a
// follower asks the leader for one. once the local state machine has applied
// up to the returned index, a local read is linearizable.
func (n *Node) FollowerReadIndex(ctx context.Context) (uint64, error) {
	n.mu.Lock()
	leader, isLeader := n.leaderID, n.state == Leader
	n.mu.Unlock()
	if isLeader {
		return n.ReadIndex(ctx)
	}
	if leader == "" {
		return 0, ErrNoLeader
	}
	resp, err := n.trans.ReadIndex(ctx, leader, &raftpb.ReadIndexRequest{Group: n.cfg.Group})
	if err != nil {
		return 0, err
	}
	if !resp.Ok {
		return 0, ErrNoLeader
	}
	return resp.Index, nil
}
