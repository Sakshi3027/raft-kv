package raft

import (
	"context"
	"time"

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
	if n.cfg.Storage != nil {
		// snapshot first, then delete the log. a crash in between just
		// leaves some extra entries that load() skips.
		must("save snapshot", n.cfg.Storage.SaveSnapshot(index, term, data))
		must("compact log", n.cfg.Storage.CompactLog(index))
	}
	n.compactTo(index, term)
	n.snapData = data
}

func (n *Node) sendSnapshot(peer string, term uint64) bool {
	n.mu.Lock()
	if n.state != Leader || n.currentTerm != term {
		n.mu.Unlock()
		return false
	}
	req := &raftpb.InstallSnapshotRequest{
		Term:              term,
		LeaderId:          n.cfg.ID,
		LastIncludedIndex: n.snapIndex,
		LastIncludedTerm:  n.snapTerm,
		Data:              n.snapData,
	}
	n.mu.Unlock()

	// snapshots can be big, give them more time than a heartbeat
	ctx, cancel := context.WithTimeout(context.Background(), 10*n.cfg.HeartbeatInterval)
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

	if n.cfg.Storage != nil {
		must("save snapshot", n.cfg.Storage.SaveSnapshot(idx, term, req.Data))
	}
	// if we have the entry the snapshot ends at, everything after it is
	// still good. otherwise our log is useless, drop all of it.
	if idx <= n.lastIndex() && n.termAt(idx) == term {
		n.compactTo(idx, term)
		if n.cfg.Storage != nil {
			must("compact log", n.cfg.Storage.CompactLog(idx))
		}
	} else {
		n.log = nil
		n.snapIndex, n.snapTerm = idx, term
		n.persistedIndex = idx
		if n.cfg.Storage != nil {
			must("clear log", n.cfg.Storage.TruncateLog(0))
		}
	}
	n.snapData = req.Data

	n.setCommitIndex(max(n.commitIndex, idx))
	n.lastApplied = idx
	n.pendingSnap = req.Data
	n.applyCond.Broadcast()
	return resp
}
