package fault

import (
	"context"
	"testing"
	"time"

	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

type echo struct{ calls int }

func (e *echo) RequestVote(context.Context, string, *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	e.calls++
	return &raftpb.RequestVoteResponse{VoteGranted: true}, nil
}
func (e *echo) AppendEntries(context.Context, string, *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	e.calls++
	return &raftpb.AppendEntriesResponse{Success: true}, nil
}
func (e *echo) InstallSnapshot(context.Context, string, *raftpb.InstallSnapshotRequest) (*raftpb.InstallSnapshotResponse, error) {
	e.calls++
	return &raftpb.InstallSnapshotResponse{}, nil
}

func (e *echo) ReadIndex(context.Context, string, *raftpb.ReadIndexRequest) (*raftpb.ReadIndexResponse, error) {
	e.calls++
	return &raftpb.ReadIndexResponse{Ok: true}, nil
}

func TestNetworkRules(t *testing.T) {
	net := NewNetwork()
	inner := &echo{}
	tr := &Transport{Net: net, From: "n1", Inner: inner}
	ctx := context.Background()
	send := func() error {
		_, err := tr.RequestVote(ctx, "n2", &raftpb.RequestVoteRequest{})
		return err
	}

	if err := send(); err != nil {
		t.Fatalf("healthy network dropped a message: %v", err)
	}

	net.Partition([]string{"n1"}, []string{"n2", "n3"})
	if err := send(); err == nil {
		t.Fatal("message crossed a partition")
	}
	net.Heal()
	if err := send(); err != nil {
		t.Fatalf("still blocked after heal: %v", err)
	}

	// one way: n2 -> n1 cut, so n1's request lands but the reply doesn't
	net.mu.Lock()
	net.blocked[[2]string{"n2", "n1"}] = true
	net.mu.Unlock()
	before := inner.calls
	if err := send(); err == nil {
		t.Fatal("reply should have been lost")
	}
	if inner.calls != before+1 {
		t.Fatal("request should still have reached the peer")
	}
	net.Heal()

	net.SetDropRate(1)
	if err := send(); err == nil {
		t.Fatal("drop rate 1 should drop everything")
	}
	net.SetDropRate(0)

	net.SetLatency(30*time.Millisecond, 30*time.Millisecond)
	start := time.Now()
	send()
	if time.Since(start) < 30*time.Millisecond {
		t.Fatal("latency not applied")
	}
}
