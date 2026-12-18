package raft

import (
	"fmt"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

// Storage is where raft keeps what it must not forget across a crash:
// term and vote (so it never votes twice in a term) and the log.
// nil storage = everything in memory, which is what most tests use.
type Storage interface {
	SaveState(term uint64, votedFor string) error
	LoadState() (term uint64, votedFor string, err error)
	AppendLog(entries []*raftpb.LogEntry) error
	TruncateLog(from uint64) error
	CompactLog(upto uint64) error
	LoadLog() ([]*raftpb.LogEntry, error)
	SaveSnapshot(index, term uint64, data []byte) error
	LoadSnapshot() (index, term uint64, data []byte, err error)
}

// if a write to disk fails we can't keep going without risking breaking
// raft's guarantees, so crash. the node comes back from what is on disk.
func must(what string, err error) {
	if err != nil {
		panic(fmt.Sprintf("raft: %s: %v", what, err))
	}
}

// caller holds n.mu. has to run before we reply to anyone with the new
// term or vote.
func (n *Node) persistState() {
	if n.cfg.Storage != nil {
		must("save state", n.cfg.Storage.SaveState(n.currentTerm, n.votedFor))
	}
}

// load reads whatever an earlier run left on disk
func (n *Node) load() error {
	s := n.cfg.Storage
	if s == nil {
		return nil
	}
	term, vote, err := s.LoadState()
	if err != nil {
		return fmt.Errorf("load state: %w", err)
	}
	snapIndex, snapTerm, snapData, err := s.LoadSnapshot()
	if err != nil {
		return fmt.Errorf("load snapshot: %w", err)
	}
	log, err := s.LoadLog()
	if err != nil {
		return fmt.Errorf("load log: %w", err)
	}
	for len(log) > 0 && log[0].Index <= snapIndex {
		log = log[1:] // crashed between saving a snapshot and compacting
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	n.currentTerm, n.votedFor = term, vote
	n.log = log
	defer func() {
		n.persistedIndex = n.lastIndex()
		n.recomputeMembers()
	}()
	if snapIndex > 0 {
		members, inner, err := unwrapSnapshot(snapData)
		if err != nil {
			return fmt.Errorf("decode snapshot: %w", err)
		}
		n.snapIndex, n.snapTerm, n.snapData, n.snapMembers = snapIndex, snapTerm, snapData, members
		// the snapshot only ever holds committed entries
		n.commitIndex, n.lastApplied = snapIndex, snapIndex
		n.pendingSnap = inner
	}
	return nil
}

// runPersister is the group commit loop. one fsync covers every entry that
// was proposed since the last one, and it happens without holding n.mu, so
// heartbeats, replication and reads keep going while the disk is busy.
func (n *Node) runPersister() {
	defer n.wg.Done()
	for {
		select {
		case <-n.stopCh:
			return
		case <-n.persistKick:
		}

		n.mu.Lock()
		if n.persistedIndex >= n.lastIndex() {
			n.mu.Unlock()
			continue
		}
		entries := n.entriesFrom(n.persistedIndex + 1)
		target := n.lastIndex()
		epoch := n.diskEpoch.Load()
		n.mu.Unlock()

		n.diskMu.Lock()
		wrote := false
		if n.diskEpoch.Load() == epoch { // log didn't change under us
			if n.cfg.Storage != nil {
				must("append log", n.cfg.Storage.AppendLog(entries))
			}
			wrote = true
		}
		n.diskMu.Unlock()

		n.mu.Lock()
		if wrote && n.diskEpoch.Load() == epoch && target > n.persistedIndex {
			n.persistedIndex = target
			if n.state == Leader {
				n.advanceCommit()
			}
		}
		n.mu.Unlock()
	}
}
