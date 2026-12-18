package storage

import (
	"testing"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

func entries(from, to, term uint64) []*raftpb.LogEntry {
	var out []*raftpb.LogEntry
	for i := from; i <= to; i++ {
		out = append(out, &raftpb.LogEntry{Index: i, Term: term, Command: []byte{byte(i)}})
	}
	return out
}

func TestSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	s.SaveState(5, "n2")
	s.AppendLog(entries(1, 10, 1))
	s.TruncateLog(8)              // drop 8..10
	s.AppendLog(entries(8, 9, 2)) // replaced in a later term
	s.SaveSnapshot(3, 1, []byte("snap"))
	s.CompactLog(3)
	s.Close()

	s, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	term, vote, _ := s.LoadState()
	if term != 5 || vote != "n2" {
		t.Fatalf("state = %d %q", term, vote)
	}
	log, _ := s.LoadLog()
	if len(log) != 6 || log[0].Index != 4 || log[len(log)-1].Index != 9 || log[len(log)-1].Term != 2 {
		t.Fatalf("log after reopen: first=%v last=%v len=%d", log[0], log[len(log)-1], len(log))
	}
	idx, st, data, _ := s.LoadSnapshot()
	if idx != 3 || st != 1 || string(data) != "snap" {
		t.Fatalf("snapshot = %d %d %q", idx, st, data)
	}
}

func TestEmpty(t *testing.T) {
	s, _ := Open("")
	defer s.Close()
	if term, vote, err := s.LoadState(); term != 0 || vote != "" || err != nil {
		t.Fatal("fresh store should have no state")
	}
	if idx, _, _, err := s.LoadSnapshot(); idx != 0 || err != nil {
		t.Fatal("fresh store should have no snapshot")
	}
}
