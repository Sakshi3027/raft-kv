package server

import (
	"context"
	"errors"

	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/proto/kvpb"
	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

func (s *Server) AddNode(ctx context.Context, req *kvpb.AddNodeRequest) (*kvpb.MembershipResponse, error) {
	n := req.GetNode()
	if n.GetId() == "" || n.GetRaftAddr() == "" {
		return &kvpb.MembershipResponse{Status: kvpb.Status_OK, Error: "need an id and a raft address"}, nil
	}
	err := s.node.AddMember(ctx, &raftpb.Member{Id: n.Id, RaftAddr: n.RaftAddr, ClientAddr: n.ClientAddr})
	return s.membershipResponse(err), nil
}

func (s *Server) RemoveNode(ctx context.Context, req *kvpb.RemoveNodeRequest) (*kvpb.MembershipResponse, error) {
	return s.membershipResponse(s.node.RemoveMember(ctx, req.Id)), nil
}

func (s *Server) Members(context.Context, *kvpb.MembersRequest) (*kvpb.MembershipResponse, error) {
	return s.membershipResponse(nil), nil
}

func (s *Server) membershipResponse(err error) *kvpb.MembershipResponse {
	resp := &kvpb.MembershipResponse{Status: kvpb.Status_OK, Leader: s.node.Status().Leader}
	switch {
	case errors.Is(err, raft.ErrNotLeader):
		return &kvpb.MembershipResponse{Status: kvpb.Status_NOT_LEADER, LeaderHint: s.leaderHint()}
	case errors.Is(err, raft.ErrNotReady), errors.Is(err, context.DeadlineExceeded):
		return &kvpb.MembershipResponse{Status: kvpb.Status_TIMEOUT}
	case err != nil:
		resp.Error = err.Error()
	}
	s.hintsMu.Lock()
	defer s.hintsMu.Unlock()
	for _, m := range s.node.Members() {
		addr := m.ClientAddr
		if addr == "" {
			addr = s.clientAddrs[m.Id]
		}
		resp.Nodes = append(resp.Nodes, &kvpb.NodeInfo{Id: m.Id, RaftAddr: m.RaftAddr, ClientAddr: addr})
	}
	return resp
}
