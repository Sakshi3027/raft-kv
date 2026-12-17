package raft

import (
	"testing"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

func TestLogHelpers(t *testing.T) {
	n := NewNode(DefaultConfig("n1", nil), nil)
	if n.lastIndex() != 0 || n.termAt(0) != 0 || n.entryAt(1) != nil {
		t.Fatal("empty log should look empty")
	}

	n.appendEntries(
		&raftpb.LogEntry{Index: 1, Term: 1},
		&raftpb.LogEntry{Index: 2, Term: 1},
		&raftpb.LogEntry{Index: 3, Term: 2},
	)
	if n.lastIndex() != 3 || n.termAt(3) != 2 || n.termAt(4) != 0 {
		t.Fatalf("got last=%d term(3)=%d", n.lastIndex(), n.termAt(3))
	}
	if got := n.entriesFrom(2); len(got) != 2 || got[0].Index != 2 {
		t.Fatalf("entriesFrom(2) = %v", got)
	}

	n.truncateFrom(2)
	if n.lastIndex() != 1 {
		t.Fatalf("after truncate last=%d, want 1", n.lastIndex())
	}
}
