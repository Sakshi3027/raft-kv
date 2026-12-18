package raft

import (
	"bytes"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

// FuzzAppendEntries throws a sequence of AppendEntries at a follower, built
// from the fuzzer's bytes: any term, any prevLogIndex, entries that may or may
// not line up with the log. a real leader never sends most of these, but a
// follower still has to keep its log in one piece whatever arrives.
//
//	go test -run=^$ -fuzz=FuzzAppendEntries -fuzztime=60s ./internal/raft
func FuzzAppendEntries(f *testing.F) {
	f.Add([]byte{1, 0, 0, 3, 1, 1, 1, 2})
	f.Add([]byte{2, 0, 0, 2, 1, 2, 2, 1, 3, 1, 2, 0, 0})
	f.Add([]byte{1, 0, 0, 4, 1, 1, 1, 1, 9, 3, 2, 1, 2, 3, 2, 1, 5, 4})
	f.Fuzz(func(t *testing.T, data []byte) {
		cfg := DefaultConfig("n1", []string{"n2", "n3"})
		cfg.ElectionTimeoutMin, cfg.ElectionTimeoutMax = time.Hour, time.Hour
		n := NewNode(cfg, nil)
		n.Start()
		defer n.Stop()

		r := bytes.NewReader(data)
		next := func(mod int) uint64 {
			b, err := r.ReadByte()
			if err != nil {
				return 0
			}
			return uint64(int(b) % mod)
		}
		var lastCommit uint64
		for r.Len() > 0 {
			n.mu.Lock()
			last := n.lastIndex()
			n.mu.Unlock()

			req := &raftpb.AppendEntriesRequest{Term: 1 + next(5), LeaderId: "n2"}
			req.PrevLogIndex = next(int(last) + 3)
			req.PrevLogTerm = next(6)
			count := next(5)
			term := uint64(1)
			for i := uint64(0); i < count; i++ {
				term += next(2) // terms in a leader's log never go down
				e := &raftpb.LogEntry{Index: req.PrevLogIndex + 1 + i, Term: min(term, req.Term), Command: []byte{byte(i)}}
				if next(16) == 0 {
					e.Index = next(int(last) + 5) // a broken request: indexes that don't line up
				}
				req.Entries = append(req.Entries, e)
			}
			req.LeaderCommit = next(int(last) + int(count) + 2)

			resp := n.HandleAppendEntries(proto.Clone(req).(*raftpb.AppendEntriesRequest))

			n.mu.Lock()
			last = n.lastIndex()
			for i := n.snapIndex + 1; i <= last; i++ {
				if e := n.entryAt(i); e.Index != i {
					n.mu.Unlock()
					t.Fatalf("log slot %d holds entry %d", i, e.Index)
				}
				if i > n.snapIndex+1 && n.termAt(i) < n.termAt(i-1) {
					n.mu.Unlock()
					t.Fatalf("term goes down in the log at %d: %d after %d", i, n.termAt(i), n.termAt(i-1))
				}
			}
			if n.commitIndex > last {
				n.mu.Unlock()
				t.Fatalf("commit index %d past the end of the log %d", n.commitIndex, last)
			}
			if n.commitIndex < lastCommit {
				n.mu.Unlock()
				t.Fatalf("commit index went back from %d to %d", lastCommit, n.commitIndex)
			}
			lastCommit = n.commitIndex
			if resp.Success {
				for _, e := range req.Entries {
					if e.Index > last || n.termAt(e.Index) != e.Term {
						n.mu.Unlock()
						t.Fatalf("said yes but entry %d (term %d) isn't in the log", e.Index, e.Term)
					}
				}
			}
			n.mu.Unlock()
		}
	})
}

// FuzzUnwrapSnapshot: whatever bytes arrive as a snapshot, unwrapping them
// returns an error or a result, never a panic. and wrap -> unwrap round trips.
func FuzzUnwrapSnapshot(f *testing.F) {
	f.Add([]byte{})
	f.Add(wrapSnapshot([]*raftpb.Member{{Id: "n1", RaftAddr: "a:1"}}, []byte("state")))
	f.Fuzz(func(t *testing.T, b []byte) {
		members, data, err := unwrapSnapshot(b)
		if err != nil {
			return
		}
		m2, d2, err := unwrapSnapshot(wrapSnapshot(members, data))
		if err != nil || len(m2) != len(members) || !bytes.Equal(d2, data) {
			t.Fatalf("round trip changed the snapshot: %v", err)
		}
	})
}
