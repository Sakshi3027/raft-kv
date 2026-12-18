// Package transport carries raft rpcs between nodes over grpc.
package transport

import (
	"context"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

// Client implements raft.Transport. connections are opened on first use
// and reused after that. grpc reconnects on its own if a peer restarts.
type Client struct {
	addrs map[string]string // peer id -> raft address

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
	// with multi-raft every group has its own member list. a connection
	// stays open while any group still has that peer.
	groups map[uint32]map[string]bool
}

func NewClient(addrs map[string]string) *Client {
	return &Client{addrs: addrs, conns: map[string]*grpc.ClientConn{}, groups: map[uint32]map[string]bool{}}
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
	// passthrough: resolve the name on every connect attempt. grpc's default
	// dns resolver backs off on failed lookups, so a peer whose container was
	// down (no dns record) stayed unreachable for seconds after it came back.
	conn, err := grpc.NewClient("passthrough:///"+addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		// grpc's default reconnect backoff grows to 2 minutes. a restarted
		// peer should hear from us within a few heartbeats, not minutes.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
			MinConnectTimeout: time.Second,
		}),
		// a peer whose container or VM dies never sends a FIN or RST, so
		// without pings we keep writing into a dead connection until TCP's
		// retransmit timer gives up, seconds to minutes later
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                keepaliveTime,
			Timeout:             time.Second,
			PermitWithoutStream: true,
		}),
	)
	if err != nil {
		return nil, err
	}
	c.conns[peer] = conn
	return raftpb.NewRaftClient(conn), nil
}

// SetPeers swaps in a new peer list after a membership change in group 0
func (c *Client) SetPeers(members []*raftpb.Member, self string) {
	c.SetGroupPeers(0, members, self)
}

// SetGroupPeers records group's members after a membership change. members
// with no raft address (from an old bootstrap config) keep what we had.
func (c *Client) SetGroupPeers(group uint32, members []*raftpb.Member, self string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	mine := map[string]bool{}
	for _, m := range members {
		if m.Id == self {
			continue
		}
		mine[m.Id] = true
		if m.RaftAddr == "" || m.RaftAddr == c.addrs[m.Id] {
			continue
		}
		c.addrs[m.Id] = m.RaftAddr
		if conn, ok := c.conns[m.Id]; ok { // address changed, reconnect
			conn.Close()
			delete(c.conns, m.Id)
		}
	}
	c.groups[group] = mine
	keep := map[string]bool{}
	for _, g := range c.groups {
		for id := range g {
			keep[id] = true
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

const keepaliveTime = 2 * time.Second

// NewServer makes a grpc server for raft traffic that accepts our keepalive
// pings (grpc's default policy kills connections that ping this often)
func NewServer(nodes ...*raft.Node) *grpc.Server {
	s := grpc.NewServer(grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
		MinTime:             keepaliveTime / 2,
		PermitWithoutStream: true,
	}))
	RegisterRaft(s, nodes...)
	return s
}

// Server exposes one or more raft nodes over grpc, picked by the group on
// each request.
type Server struct {
	raftpb.UnimplementedRaftServer
	nodes []*raft.Node // index = group
}

// RegisterRaft hooks nodes up to a grpc server, nodes[g] handles group g
func RegisterRaft(s *grpc.Server, nodes ...*raft.Node) {
	raftpb.RegisterRaftServer(s, &Server{nodes: nodes})
}

func (s *Server) node(group uint32) (*raft.Node, error) {
	if int(group) >= len(s.nodes) || s.nodes[group] == nil {
		return nil, status.Errorf(codes.NotFound, "no raft group %d here", group)
	}
	return s.nodes[group], nil
}

func (s *Server) RequestVote(_ context.Context, req *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	n, err := s.node(req.Group)
	if err != nil {
		return nil, err
	}
	return n.HandleRequestVote(req), nil
}

func (s *Server) AppendEntries(_ context.Context, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	n, err := s.node(req.Group)
	if err != nil {
		return nil, err
	}
	return n.HandleAppendEntries(req), nil
}

func (s *Server) InstallSnapshot(_ context.Context, req *raftpb.InstallSnapshotRequest) (*raftpb.InstallSnapshotResponse, error) {
	n, err := s.node(req.Group)
	if err != nil {
		return nil, err
	}
	return n.HandleInstallSnapshot(req), nil
}

func (s *Server) ReadIndex(ctx context.Context, req *raftpb.ReadIndexRequest) (*raftpb.ReadIndexResponse, error) {
	n, err := s.node(req.Group)
	if err != nil {
		return nil, err
	}
	return n.HandleReadIndex(ctx, req), nil
}

var _ raft.Transport = (*Client)(nil)
