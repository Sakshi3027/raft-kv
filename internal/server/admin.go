package server

import (
	"context"
	"errors"
	"fmt"

	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/proto/kvpb"
	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

// membership changes are per group, raftctl runs them on every group

func (s *Server) group(id uint32) (Group, *kvpb.MembershipResponse) {
	if int(id) >= len(s.groups) {
		return Group{}, &kvpb.MembershipResponse{Status: kvpb.Status_OK, Shards: uint32(len(s.groups)),
			Error: fmt.Sprintf("no group %d, the cluster has %d", id, len(s.groups))}
	}
	g := s.groups[id]
	if g.Node == nil { // hosted elsewhere
		return g, &kvpb.MembershipResponse{Status: kvpb.Status_NOT_LEADER, LeaderHint: s.leaderHint(g), Shards: uint32(len(s.groups))}
	}
	return g, nil
}

func (s *Server) AddNode(ctx context.Context, req *kvpb.AddNodeRequest) (*kvpb.MembershipResponse, error) {
	n := req.GetNode()
	if n.GetId() == "" || n.GetRaftAddr() == "" {
		return &kvpb.MembershipResponse{Status: kvpb.Status_OK, Error: "need an id and a raft address"}, nil
	}
	g, bad := s.group(req.Group)
	if bad != nil {
		return bad, nil
	}
	err := g.Node.AddMember(ctx, &raftpb.Member{Id: n.Id, RaftAddr: n.RaftAddr, ClientAddr: n.ClientAddr})
	return s.membershipResponse(g, err), nil
}

func (s *Server) RemoveNode(ctx context.Context, req *kvpb.RemoveNodeRequest) (*kvpb.MembershipResponse, error) {
	g, bad := s.group(req.Group)
	if bad != nil {
		return bad, nil
	}
	return s.membershipResponse(g, g.Node.RemoveMember(ctx, req.Id)), nil
}

func (s *Server) Members(_ context.Context, req *kvpb.MembersRequest) (*kvpb.MembershipResponse, error) {
	g, bad := s.group(req.Group)
	if bad != nil {
		return bad, nil
	}
	return s.membershipResponse(g, nil), nil
}

func (s *Server) membershipResponse(g Group, err error) *kvpb.MembershipResponse {
	resp := &kvpb.MembershipResponse{Status: kvpb.Status_OK, Leader: g.Node.Status().Leader, Shards: uint32(len(s.groups))}
	switch {
	case errors.Is(err, raft.ErrNotLeader):
		return &kvpb.MembershipResponse{Status: kvpb.Status_NOT_LEADER, LeaderHint: s.leaderHint(g), Shards: uint32(len(s.groups))}
	case errors.Is(err, raft.ErrNotReady), errors.Is(err, context.DeadlineExceeded):
		return &kvpb.MembershipResponse{Status: kvpb.Status_TIMEOUT}
	case err != nil:
		resp.Error = err.Error()
	}
	s.hintsMu.Lock()
	defer s.hintsMu.Unlock()
	for _, m := range g.Node.Members() {
		addr := m.ClientAddr
		if addr == "" {
			addr = s.clientAddrs[m.Id]
		}
		resp.Nodes = append(resp.Nodes, &kvpb.NodeInfo{Id: m.Id, RaftAddr: m.RaftAddr, ClientAddr: addr})
	}
	return resp
}
