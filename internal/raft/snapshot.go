package raft

import (
	"context"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

// Snapshot is called by the state machine once it has applied index and
// serialized itself into data. everything up to index can go from the log.
func (n *Node) Snapshot(index uint64, data []byte) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if index <= n.snapIndex || index > n.lastApplied {
		return
	}
	term := n.termAt(index)
	members, _ := n.membersAt(index) // has to be read before the log goes
	env := wrapSnapshot(members, data)
	// snapshot first, then delete the log. a crash in between just
	// leaves some extra entries that load() skips.
	n.diskWrite(false, func(s Storage) {
		must("save snapshot", s.SaveSnapshot(index, term, env))
		must("compact log", s.CompactLog(index))
	})
	n.compactTo(index, term)
	n.snapData, n.snapMembers = env, members
}

// raft keeps the config next to the state machine's bytes, so a node that
// loads a snapshot also knows who's in the cluster
func wrapSnapshot(members []*raftpb.Member, data []byte) []byte {
	b, err := proto.Marshal(&raftpb.SnapshotEnvelope{Membership: &raftpb.Membership{Members: members}, Data: data})
	must("encode snapshot", err)
	return b
}

func unwrapSnapshot(b []byte) ([]*raftpb.Member, []byte, error) {
	env := &raftpb.SnapshotEnvelope{}
	if err := proto.Unmarshal(b, env); err != nil {
		return nil, nil, err
	}
	return env.GetMembership().GetMembers(), env.Data, nil
}

func (n *Node) sendSnapshot(peer string, term uint64) bool {
	n.mu.Lock()
	if n.state != Leader || n.currentTerm != term {
		n.mu.Unlock()
		return false
	}
	req := &raftpb.InstallSnapshotRequest{
		Group:             n.cfg.Group,
		Term:              term,
		LeaderId:          n.cfg.ID,
		LastIncludedIndex: n.snapIndex,
		LastIncludedTerm:  n.snapTerm,
		Data:              n.snapData,
	}
	n.mu.Unlock()

	// snapshots can be big. a fixed timeout means a big enough one never
	// makes it, so allow a second per 8MB on top of the normal rpc timeout
	timeout := max(n.cfg.RPCTimeout, 10*n.cfg.HeartbeatInterval) + time.Duration(len(req.Data)/(8<<20))*time.Second
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	resp, err := n.trans.InstallSnapshot(ctx, peer, req)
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
	if req.LastIncludedIndex > n.matchIndex[peer] {
		n.matchIndex[peer] = req.LastIncludedIndex
	}
	if req.LastIncludedIndex+1 > n.nextIndex[peer] {
		n.nextIndex[peer] = req.LastIncludedIndex + 1
	}
	n.advanceCommit()
	return true
}

// HandleInstallSnapshot is the follower side: replace our log (or the
// front of it) with the leader's snapshot.
func (n *Node) HandleInstallSnapshot(req *raftpb.InstallSnapshotRequest) *raftpb.InstallSnapshotResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term > n.currentTerm {
		n.becomeFollower(req.Term)
	}
	resp := &raftpb.InstallSnapshotResponse{Term: n.currentTerm}
	if req.Term < n.currentTerm {
		return resp
	}
	n.becomeFollower(req.Term)
	n.leaderID = req.LeaderId
	n.lastLeaderContact = time.Now()
	n.resetElectionTimer()

	idx, term := req.LastIncludedIndex, req.LastIncludedTerm
	if idx <= n.snapIndex || idx <= n.lastApplied {
		return resp // we already have this (or newer)
	}

	n.diskWrite(true, func(s Storage) { must("save snapshot", s.SaveSnapshot(idx, term, req.Data)) })
	// if we have the entry the snapshot ends at, everything after it is
	// still good. otherwise our log is useless, drop all of it.
	if idx <= n.lastIndex() && n.termAt(idx) == term {
		n.compactTo(idx, term)
		n.diskWrite(false, func(s Storage) { must("compact log", s.CompactLog(idx)) })
	} else {
		n.log = nil
		n.snapIndex, n.snapTerm = idx, term
		n.persistedIndex = idx
		n.diskWrite(true, func(s Storage) { must("clear log", s.TruncateLog(0)) })
	}
	members, inner, err := unwrapSnapshot(req.Data)
	must("decode snapshot", err)
	n.snapData, n.snapMembers = req.Data, members
	n.recomputeMembers()

	n.setCommitIndex(max(n.commitIndex, idx))
	n.lastApplied = idx
	n.pendingSnap = inner
	n.applyCond.Broadcast()
	return resp
}
