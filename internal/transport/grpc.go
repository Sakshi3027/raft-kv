// Package transport carries raft rpcs between nodes over grpc.
package transport

import (
	"context"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

// Client implements raft.Transport. connections are opened on first use
// and reused after that. grpc reconnects on its own if a peer restarts.
type Client struct {
	addrs map[string]string // peer id -> raft address

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

func NewClient(addrs map[string]string) *Client {
	return &Client{addrs: addrs, conns: map[string]*grpc.ClientConn{}}
}

func (c *Client) client(peer string) (raftpb.RaftClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if conn, ok := c.conns[peer]; ok {
		return raftpb.NewRaftClient(conn), nil
	}
	addr, ok := c.addrs[peer]
	if !ok {
		return nil, fmt.Errorf("no address for peer %q", peer)
	}
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		// grpc's default reconnect backoff grows to 2 minutes. a restarted
		// peer should hear from us within a few heartbeats, not minutes.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
			MinConnectTimeout: time.Second,
		}),
	)
	if err != nil {
		return nil, err
	}
	c.conns[peer] = conn
	return raftpb.NewRaftClient(conn), nil
}

// SetPeers swaps in a new peer list after a membership change. members
// with no raft address (from an old bootstrap config) keep what we had.
func (c *Client) SetPeers(members []*raftpb.Member, self string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	keep := map[string]bool{}
	for _, m := range members {
		if m.Id == self {
			continue
		}
		keep[m.Id] = true
		if m.RaftAddr == "" || m.RaftAddr == c.addrs[m.Id] {
			continue
		}
		c.addrs[m.Id] = m.RaftAddr
		if conn, ok := c.conns[m.Id]; ok { // address changed, reconnect
			conn.Close()
			delete(c.conns, m.Id)
		}
	}
	for id, conn := range c.conns {
		if !keep[id] {
			conn.Close()
			delete(c.conns, id)
		}
	}
}

func (c *Client) RequestVote(ctx context.Context, peer string, req *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	cl, err := c.client(peer)
	if err != nil {
		return nil, err
	}
	return cl.RequestVote(ctx, req)
}

func (c *Client) AppendEntries(ctx context.Context, peer string, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	cl, err := c.client(peer)
	if err != nil {
		return nil, err
	}
	return cl.AppendEntries(ctx, req)
}

func (c *Client) InstallSnapshot(ctx context.Context, peer string, req *raftpb.InstallSnapshotRequest) (*raftpb.InstallSnapshotResponse, error) {
	cl, err := c.client(peer)
	if err != nil {
		return nil, err
	}
	return cl.InstallSnapshot(ctx, req)
}

func (c *Client) ReadIndex(ctx context.Context, peer string, req *raftpb.ReadIndexRequest) (*raftpb.ReadIndexResponse, error) {
	cl, err := c.client(peer)
	if err != nil {
		return nil, err
	}
	return cl.ReadIndex(ctx, req)
}

func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, conn := range c.conns {
		conn.Close()
	}
	c.conns = map[string]*grpc.ClientConn{}
}

// Server exposes a raft.Node over grpc.
type Server struct {
	raftpb.UnimplementedRaftServer
	node *raft.Node
}

// RegisterRaft hooks node up to a grpc server
func RegisterRaft(s *grpc.Server, node *raft.Node) {
	raftpb.RegisterRaftServer(s, &Server{node: node})
}

func (s *Server) RequestVote(_ context.Context, req *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	return s.node.HandleRequestVote(req), nil
}

func (s *Server) AppendEntries(_ context.Context, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	return s.node.HandleAppendEntries(req), nil
}

func (s *Server) InstallSnapshot(_ context.Context, req *raftpb.InstallSnapshotRequest) (*raftpb.InstallSnapshotResponse, error) {
	return s.node.HandleInstallSnapshot(req), nil
}

func (s *Server) ReadIndex(ctx context.Context, req *raftpb.ReadIndexRequest) (*raftpb.ReadIndexResponse, error) {
	return s.node.HandleReadIndex(ctx, req), nil
}

var _ raft.Transport = (*Client)(nil)
