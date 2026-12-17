package proto_test

import (
	"context"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/Sakshi3027/raft-kv/proto/kvpb"
	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

// fake servers, just enough to check the generated code works end to end

type fakeRaft struct {
	raftpb.UnimplementedRaftServer
}

func (fakeRaft) RequestVote(_ context.Context, req *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	return &raftpb.RequestVoteResponse{Term: req.Term, VoteGranted: true}, nil
}

type fakeKV struct {
	kvpb.UnimplementedKVServer
}

func (fakeKV) Put(context.Context, *kvpb.PutRequest) (*kvpb.PutResponse, error) {
	return &kvpb.PutResponse{Status: kvpb.Status_NOT_LEADER, LeaderHint: "node2:7000"}, nil
}

func dial(t *testing.T) *grpc.ClientConn {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	raftpb.RegisterRaftServer(srv, fakeRaft{})
	kvpb.RegisterKVServer(srv, fakeKV{})
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func TestRaftRoundTrip(t *testing.T) {
	c := raftpb.NewRaftClient(dial(t))
	resp, err := c.RequestVote(context.Background(), &raftpb.RequestVoteRequest{Term: 3, CandidateId: "n1"})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Term != 3 || !resp.VoteGranted {
		t.Fatalf("got %+v", resp)
	}
}

func TestKVNotLeader(t *testing.T) {
	c := kvpb.NewKVClient(dial(t))
	resp, err := c.Put(context.Background(), &kvpb.PutRequest{Key: "a", Value: []byte("1")})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Status != kvpb.Status_NOT_LEADER || resp.LeaderHint != "node2:7000" {
		t.Fatalf("got %+v", resp)
	}
}

// AppendEntries isn't implemented on the fake, should come back as Unimplemented
func TestUnimplemented(t *testing.T) {
	c := raftpb.NewRaftClient(dial(t))
	if _, err := c.AppendEntries(context.Background(), &raftpb.AppendEntriesRequest{}); err == nil {
		t.Fatal("expected an error")
	}
}
