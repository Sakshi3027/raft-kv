// Package server is the client facing grpc api. every request goes through
// the raft leader, followers just point the client at it.
package server

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/Sakshi3027/raft-kv/internal/kv"
	"github.com/Sakshi3027/raft-kv/internal/metrics"
	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/proto/kvpb"
	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

type Server struct {
	kvpb.UnimplementedKVServer

	node *raft.Node
	fsm  *kv.FSM

	hintsMu     sync.Mutex
	clientAddrs map[string]string // node id -> client api address, for leader hints
	timeout     time.Duration
	metrics     *metrics.Metrics // nil = not recorded
}

func New(node *raft.Node, fsm *kv.FSM, clientAddrs map[string]string) *Server {
	hints := make(map[string]string, len(clientAddrs)) // ours, SetMembers writes to it
	for id, addr := range clientAddrs {
		hints[id] = addr
	}
	return &Server{node: node, fsm: fsm, clientAddrs: hints, timeout: 2 * time.Second}
}

func (s *Server) WithMetrics(m *metrics.Metrics) *Server {
	s.metrics = m
	return s
}

func (s *Server) record(op string, start time.Time, st kvpb.Status, err error) {
	status := strings.ToLower(st.String())
	if err != nil {
		status = "error"
	}
	s.metrics.Observe(op, status, time.Since(start))
}

func (s *Server) leaderHint() string {
	leader := s.node.Status().Leader
	s.hintsMu.Lock()
	defer s.hintsMu.Unlock()
	return s.clientAddrs[leader]
}

// SetMembers updates the addresses used in leader hints after a membership
// change. it's called from raft with its lock held, so it only touches ours.
func (s *Server) SetMembers(members []*raftpb.Member) {
	s.hintsMu.Lock()
	defer s.hintsMu.Unlock()
	for _, m := range members {
		if m.ClientAddr != "" {
			s.clientAddrs[m.Id] = m.ClientAddr
		}
	}
}

func (s *Server) Put(ctx context.Context, req *kvpb.PutRequest) (*kvpb.PutResponse, error) {
	start := time.Now()
	st, err := s.write(ctx, &kvpb.Command{
		Op: kvpb.Command_PUT, Key: req.Key, Value: req.Value, ClientId: req.ClientId, Seq: req.Seq,
	})
	s.record("put", start, st, err)
	if err != nil {
		return nil, err
	}
	return &kvpb.PutResponse{Status: st, LeaderHint: s.hintIf(st)}, nil
}

func (s *Server) Delete(ctx context.Context, req *kvpb.DeleteRequest) (*kvpb.DeleteResponse, error) {
	start := time.Now()
	st, err := s.write(ctx, &kvpb.Command{
		Op: kvpb.Command_DELETE, Key: req.Key, ClientId: req.ClientId, Seq: req.Seq,
	})
	s.record("delete", start, st, err)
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

// Get doesn't go through the log. ReadIndex confirms we're still leader,
// then we wait until the store has caught up to that point and read it.
func (s *Server) Get(ctx context.Context, req *kvpb.GetRequest) (resp *kvpb.GetResponse, err error) {
	start := time.Now()
	defer func() {
		var st kvpb.Status
		if resp != nil {
			st = resp.Status
		}
		s.record("get", start, st, err)
	}()
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var readIndex uint64
	if req.AllowFollower {
		readIndex, err = s.node.FollowerReadIndex(ctx)
		if err != nil {
			return &kvpb.GetResponse{Status: kvpb.Status_TIMEOUT}, nil
		}
	} else {
		readIndex, err = s.node.ReadIndex(ctx)
	}
	if errors.Is(err, raft.ErrNotLeader) {
		return &kvpb.GetResponse{Status: kvpb.Status_NOT_LEADER, LeaderHint: s.leaderHint()}, nil
	}
	if err != nil {
		return &kvpb.GetResponse{Status: kvpb.Status_TIMEOUT}, nil
	}
	if _, err := s.fsm.WaitApplied(ctx, readIndex); err != nil {
		return &kvpb.GetResponse{Status: kvpb.Status_TIMEOUT}, nil
	}

	value, found, err := s.fsm.Store().Get(req.Key)
	if err != nil {
		return nil, err
	}
	return &kvpb.GetResponse{Status: kvpb.Status_OK, Value: value, Found: found}, nil
}
