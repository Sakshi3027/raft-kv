package kv

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/proto/kvpb"
	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

// bare-bones in-memory transport, just enough to run raft + kv together

type net struct {
	mu    sync.Mutex
	nodes map[string]*raft.Node
	down  map[string]bool
}

type tr struct {
	n    *net
	from string
}

func (t tr) get(peer string) (*raft.Node, error) {
	t.n.mu.Lock()
	defer t.n.mu.Unlock()
	if t.n.down[peer] || t.n.down[t.from] {
		return nil, errors.New("unreachable")
	}
	if n, ok := t.n.nodes[peer]; ok {
		return n, nil
	}
	return nil, errors.New("unknown peer")
}

func (t tr) RequestVote(_ context.Context, peer string, req *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	n, err := t.get(peer)
	if err != nil {
		return nil, err
	}
	return n.HandleRequestVote(req), nil
}

func (t tr) AppendEntries(_ context.Context, peer string, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	n, err := t.get(peer)
	if err != nil {
		return nil, err
	}
	return n.HandleAppendEntries(req), nil
}

func (t tr) InstallSnapshot(_ context.Context, peer string, req *raftpb.InstallSnapshotRequest) (*raftpb.InstallSnapshotResponse, error) {
	n, err := t.get(peer)
	if err != nil {
		return nil, err
	}
	return n.HandleInstallSnapshot(req), nil
}

func (t tr) ReadIndex(ctx context.Context, peer string, req *raftpb.ReadIndexRequest) (*raftpb.ReadIndexResponse, error) {
	n, err := t.get(peer)
	if err != nil {
		return nil, err
	}
	return n.HandleReadIndex(ctx, req), nil
}

type replica struct {
	node *raft.Node
	fsm  *FSM
}

func startReplicas(t *testing.T, size int) []replica {
	t.Helper()
	reps, _ := startReplicasSnap(t, size, 0)
	return reps
}

func startReplicasSnap(t *testing.T, size int, snapEvery uint64) ([]replica, *net) {
	t.Helper()
	nw := &net{nodes: map[string]*raft.Node{}, down: map[string]bool{}}
	var ids []string
	for i := 1; i <= size; i++ {
		ids = append(ids, fmt.Sprintf("n%d", i))
	}

	ctx, cancel := context.WithCancel(context.Background())
	var fsmWG sync.WaitGroup
	var reps []replica
	for _, id := range ids {
		var peers []string
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		node := raft.NewNode(raft.DefaultConfig(id, peers), tr{nw, id})
		store, err := Open("")
		if err != nil {
			t.Fatal(err)
		}
		fsm := NewFSM(store)
		fsm.EnableSnapshots(node, snapEvery)
		fsmWG.Add(1)
		go func() {
			defer fsmWG.Done()
			fsm.Run(ctx, node.ApplyCh())
		}()
		nw.nodes[id] = node
		reps = append(reps, replica{node, fsm})
	}
	for _, r := range reps {
		r.node.Start()
	}
	t.Cleanup(func() {
		cancel()
		fsmWG.Wait()
		for _, r := range reps {
			r.node.Stop()
			r.fsm.Store().Close()
		}
	})
	return reps, nw
}

func leader(t *testing.T, reps []replica) replica {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for _, r := range reps {
			if r.node.Status().State == raft.Leader {
				return r
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no leader")
	return replica{}
}

func TestReplicatedStoresMatch(t *testing.T) {
	reps := startReplicas(t, 3)
	l := leader(t, reps)

	cmds := []*kvpb.Command{
		{Op: kvpb.Command_PUT, Key: "user:1", Value: []byte("sakshi")},
		{Op: kvpb.Command_PUT, Key: "user:2", Value: []byte("tmp")},
		{Op: kvpb.Command_PUT, Key: "city", Value: []byte("boston")},
		{Op: kvpb.Command_PUT, Key: "city", Value: []byte("sf")},
		{Op: kvpb.Command_DELETE, Key: "user:2"},
	}
	var last uint64
	for _, c := range cmds {
		b, _ := EncodeCommand(c)
		idx, _, ok := l.node.Propose(b)
		if !ok {
			t.Fatal("leader changed mid test")
		}
		last = idx
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, r := range reps {
		if _, err := r.fsm.WaitApplied(ctx, last); err != nil {
			t.Fatalf("%s never applied index %d: %v", r.node.Status().ID, last, err)
		}
	}

	want := map[string]string{"user:1": "sakshi", "city": "sf"}
	for _, r := range reps {
		id := r.node.Status().ID
		for k, v := range want {
			got, found, _ := r.fsm.Store().Get(k)
			if !found || string(got) != v {
				t.Errorf("%s: %s = %q (found=%v), want %q", id, k, got, found, v)
			}
		}
		if _, found, _ := r.fsm.Store().Get("user:2"); found {
			t.Errorf("%s: user:2 should be gone", id)
		}
	}
}

// follower misses a bunch of writes, by the time it's back the log it needs
// was snapshotted away, so it has to load the leader's snapshot
func TestSnapshotCatchUp(t *testing.T) {
	reps, nw := startReplicasSnap(t, 3, 10)
	l := leader(t, reps)
	var lag replica
	for _, r := range reps {
		if r.node != l.node {
			lag = r
			break
		}
	}
	lagID := lag.node.Status().ID
	nw.mu.Lock()
	nw.down[lagID] = true
	nw.mu.Unlock()

	var last uint64
	for i := 0; i < 60; i++ {
		b, _ := EncodeCommand(&kvpb.Command{Op: kvpb.Command_PUT, Key: fmt.Sprintf("k%02d", i), Value: []byte(fmt.Sprint(i))})
		idx, _, ok := l.node.Propose(b)
		if !ok {
			t.Fatal("lost leadership")
		}
		last = idx
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := l.fsm.WaitApplied(ctx, last); err != nil {
		t.Fatal(err)
	}
	if l.node.Status().SnapIndex == 0 {
		t.Fatal("leader never took a snapshot")
	}

	nw.mu.Lock()
	nw.down[lagID] = false
	nw.mu.Unlock()
	if _, err := lag.fsm.WaitApplied(ctx, last); err != nil {
		t.Fatalf("lagging follower never caught up: %v", err)
	}
	if lag.node.Status().SnapIndex == 0 {
		t.Fatal("follower caught up without a snapshot, test isn't testing anything")
	}
	for i := 0; i < 60; i++ {
		v, found, _ := lag.fsm.Store().Get(fmt.Sprintf("k%02d", i))
		if !found || string(v) != fmt.Sprint(i) {
			t.Fatalf("k%02d = %q on the follower", i, v)
		}
	}
}
