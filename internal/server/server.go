// Package server is the client facing grpc api. every request goes through
// the raft leader, followers just point the client at it.
package server

import (
	"context"
	"time"

	"github.com/Sakshi3027/raft-kv/internal/kv"
	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/proto/kvpb"
)

type Server struct {
	kvpb.UnimplementedKVServer

	node        *raft.Node
	fsm         *kv.FSM
	clientAddrs map[string]string // node id -> client api address, for leader hints
	timeout     time.Duration
}

func New(node *raft.Node, fsm *kv.FSM, clientAddrs map[string]string) *Server {
	return &Server{node: node, fsm: fsm, clientAddrs: clientAddrs, timeout: 2 * time.Second}
}

func (s *Server) leaderHint() string {
	return s.clientAddrs[s.node.Status().Leader]
}

func (s *Server) Put(ctx context.Context, req *kvpb.PutRequest) (*kvpb.PutResponse, error) {
	st, err := s.write(ctx, &kvpb.Command{
		Op: kvpb.Command_PUT, Key: req.Key, Value: req.Value, ClientId: req.ClientId, Seq: req.Seq,
	})
	if err != nil {
		return nil, err
	}
	return &kvpb.PutResponse{Status: st, LeaderHint: s.hintIf(st)}, nil
}

func (s *Server) Delete(ctx context.Context, req *kvpb.DeleteRequest) (*kvpb.DeleteResponse, error) {
	st, err := s.write(ctx, &kvpb.Command{
		Op: kvpb.Command_DELETE, Key: req.Key, ClientId: req.ClientId, Seq: req.Seq,
	})
	if err != nil {
		return nil, err
	}
	return &kvpb.DeleteResponse{Status: st, LeaderHint: s.hintIf(st)}, nil
}

func (s *Server) hintIf(st kvpb.Status) string {
	if st == kvpb.Status_NOT_LEADER {
		return s.leaderHint()
	}
	return ""
}

// write proposes cmd and waits for it to be applied
func (s *Server) write(ctx context.Context, cmd *kvpb.Command) (kvpb.Status, error) {
	b, err := kv.EncodeCommand(cmd)
	if err != nil {
		return 0, err
	}
	index, term, ok := s.node.Propose(b)
	if !ok {
		return kvpb.Status_NOT_LEADER, nil
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	applied, err := s.fsm.WaitApplied(ctx, index)
	if err != nil {
		return kvpb.Status_TIMEOUT, nil
	}
	if applied == 0 { // was applied before we started waiting
		applied, _ = s.node.CommittedTerm(index)
	}
	// someone else's entry took this slot (we lost leadership before it
	// committed). ours is gone, client should retry.
	if applied != term {
		return kvpb.Status_TIMEOUT, nil
	}
	return kvpb.Status_OK, nil
}
