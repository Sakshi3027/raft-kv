package raft

import (
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

// membership changes are single-server changes (raft thesis 4.1): add or
// remove one node at a time. any two majorities of the old and the new
// config overlap, so there's never a moment where two leaders can win.
// a config entry takes effect as soon as it's in a node's log, committed
// or not, and the leader won't start another change until it commits.

// caller holds n.mu
func (n *Node) isMember(id string) bool {
	return slices.ContainsFunc(n.members, func(m *raftpb.Member) bool { return m.Id == id })
}

// peers is everyone in the current config except us
func (n *Node) peers() []string {
	out := make([]string, 0, len(n.members))
	for _, m := range n.members {
		if m.Id != n.cfg.ID {
			out = append(out, m.Id)
		}
	}
	return out
}

// majority of the current config
func (n *Node) quorum() int {
	return len(n.members)/2 + 1
}

func (n *Node) bootstrapMembers() []*raftpb.Member {
	if n.cfg.Join {
		return nil // we learn who we are from the leader, never bootstrap
	}
	if len(n.cfg.Members) > 0 {
		return n.cfg.Members
	}
	out := []*raftpb.Member{{Id: n.cfg.ID}}
	for _, p := range n.cfg.Peers {
		out = append(out, &raftpb.Member{Id: p})
	}
	return out
}

// membersAt is the config in effect at index: the last config entry at or
// before it, else the snapshot's, else the bootstrap one
func (n *Node) membersAt(index uint64) ([]*raftpb.Member, uint64) {
	for idx := min(index, n.lastIndex()); idx > n.snapIndex; idx-- {
		if e := n.entryAt(idx); e.Type == raftpb.EntryType_CONFIG {
			ms := &raftpb.Membership{}
			if err := proto.Unmarshal(e.Command, ms); err == nil {
				return ms.Members, idx
			}
		}
	}
	if n.snapMembers != nil {
		return n.snapMembers, 0
	}
	return n.bootstrapMembers(), 0
}

// recomputeMembers is called after anything that can change which config
// entry is the latest: appends, truncation, snapshots. caller holds n.mu.
func (n *Node) recomputeMembers() {
	ms, idx := n.membersAt(n.lastIndex())
	changed := !sameMembers(ms, n.members)
	n.members, n.configIndex = ms, idx
	if !changed {
		return
	}
	if n.state == Leader {
		n.syncReplicators()
	}
	if n.cfg.OnMembership != nil {
		n.cfg.OnMembership(cloneMembers(ms))
	}
}

func sameMembers(a, b []*raftpb.Member) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !proto.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

func cloneMembers(ms []*raftpb.Member) []*raftpb.Member {
	out := make([]*raftpb.Member, len(ms))
	for i, m := range ms {
		out[i] = proto.Clone(m).(*raftpb.Member)
	}
	return out
}

// Members returns the current config
func (n *Node) Members() []*raftpb.Member {
	n.mu.Lock()
	defer n.mu.Unlock()
	return cloneMembers(n.members)
}

// caller holds n.mu, leader only. starts a replicator for every new peer,
// the ones for removed peers notice on their own and exit.
func (n *Node) syncReplicators() {
	if n.stopped {
		return
	}
	for _, p := range n.peers() {
		if _, ok := n.kicks[p]; ok {
			continue
		}
		if _, ok := n.nextIndex[p]; !ok {
			n.nextIndex[p] = n.lastIndex() + 1
		}
		kick := make(chan struct{}, 1)
		n.kicks[p] = kick
		n.wg.Add(1)
		go n.runReplicator(p, n.currentTerm, kick)
	}
}
