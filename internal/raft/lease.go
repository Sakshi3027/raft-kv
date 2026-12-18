package raft

import (
	"slices"
	"time"
)

// leader leases (raft thesis 6.4.1). a follower ignores vote requests for
// ElectionTimeoutMin after it last heard from the leader (rpc.go), so once a
// majority has answered a heartbeat we sent at time t, nobody else can win
// an election before t + ElectionTimeoutMin. inside that window the leader
// can answer reads from its own state, no heartbeat round needed.
//
// the catch is clocks: this assumes the leader's and the followers' clocks
// tick at about the same rate. the lease only lasts LeaseSafety (default
// 90%) of the timeout to leave room for drift.

// caller holds n.mu
func (n *Node) leaseExpiry() time.Time {
	if n.state != Leader {
		return time.Time{}
	}
	// times at which each member is known to have accepted us, newest first.
	// we count ourselves as now.
	acks := []time.Time{}
	if n.isMember(n.cfg.ID) {
		acks = append(acks, time.Now())
	}
	for _, p := range n.peers() {
		acks = append(acks, n.peerAck[p]) // zero time if it never answered
	}
	slices.SortFunc(acks, func(a, b time.Time) int { return b.Compare(a) })
	q := n.quorum()
	if len(acks) < q || acks[q-1].IsZero() {
		return time.Time{}
	}
	safety := n.cfg.LeaseSafety
	if safety <= 0 || safety > 1 {
		safety = 0.9
	}
	// the q-th newest ack is the latest moment a whole majority had us
	return acks[q-1].Add(time.Duration(float64(n.cfg.ElectionTimeoutMin) * safety))
}

// caller holds n.mu
func (n *Node) hasLease() bool {
	return n.cfg.LeaseReads && time.Now().Before(n.leaseExpiry())
}
