package raft

import (
	"context"
	"errors"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

var (
	ErrChangeInProgress = errors.New("another membership change hasn't committed yet")
	ErrNotReady         = errors.New("leader hasn't committed an entry in its term yet")
	ErrUnknownMember    = errors.New("no such member")
)

// AddMember adds one node to the cluster and returns once the new config
// is committed. adding a node that's already there is a no-op.
func (n *Node) AddMember(ctx context.Context, m *raftpb.Member) error {
	return n.changeMembers(ctx, func(cur []*raftpb.Member) ([]*raftpb.Member, error) {
		if slices.ContainsFunc(cur, func(x *raftpb.Member) bool { return x.Id == m.Id }) {
			return nil, nil
		}
		return append(cloneMembers(cur), proto.Clone(m).(*raftpb.Member)), nil
	})
}

// RemoveMember takes one node out. a leader removing itself keeps leading
// until the change commits, then steps down.
func (n *Node) RemoveMember(ctx context.Context, id string) error {
	err := n.changeMembers(ctx, func(cur []*raftpb.Member) ([]*raftpb.Member, error) {
		i := slices.IndexFunc(cur, func(x *raftpb.Member) bool { return x.Id == id })
		if i < 0 {
			return nil, ErrUnknownMember
		}
		return slices.Delete(cloneMembers(cur), i, i+1), nil
	})
	if err == nil && id == n.cfg.ID {
		n.mu.Lock()
		if n.state == Leader {
			n.becomeFollower(n.currentTerm) // not a member, won't campaign again
		}
		n.mu.Unlock()
	}
	return err
}

func (n *Node) changeMembers(ctx context.Context, change func([]*raftpb.Member) ([]*raftpb.Member, error)) error {
	n.mu.Lock()
	if n.state != Leader {
		n.mu.Unlock()
		return ErrNotLeader
	}
	// a leader has to commit something in its own term before changing the
	// config, otherwise a change from the previous leader that it can't see
	// yet could combine with this one into two disjoint majorities (the bug
	// in the original single-server change rules, fixed in raft-dev 2015)
	if n.termAt(n.commitIndex) != n.currentTerm {
		n.mu.Unlock()
		return ErrNotReady
	}
	if n.configIndex > n.commitIndex {
		n.mu.Unlock()
		return ErrChangeInProgress
	}
	next, err := change(n.members)
	if err != nil || next == nil {
		n.mu.Unlock()
		return err
	}
	b, err := proto.Marshal(&raftpb.Membership{Members: next})
	if err != nil {
		n.mu.Unlock()
		return err
	}
	e := &raftpb.LogEntry{Index: n.lastIndex() + 1, Term: n.currentTerm, Type: raftpb.EntryType_CONFIG, Command: b}
	n.appendInMemory(e) // takes effect right here, see membership.go
	n.kickReplicators()
	n.mu.Unlock()

	return n.waitCommitted(ctx, e.Index, e.Term)
}

func (n *Node) waitCommitted(ctx context.Context, index, term uint64) error {
	t := time.NewTicker(2 * time.Millisecond)
	defer t.Stop()
	for {
		n.mu.Lock()
		committed := n.commitIndex >= index
		ours := n.termAt(index) == term || index <= n.snapIndex
		n.mu.Unlock()
		if committed {
			if !ours {
				return ErrNotLeader // someone else's entry won that slot
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
}
