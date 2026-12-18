// Package server is the client facing grpc api. every request goes through
// the raft leader of the key's group, other nodes just point the client at it.
package server

import (
	"context"
	"errors"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Sakshi3027/raft-kv/internal/kv"
	"github.com/Sakshi3027/raft-kv/internal/metrics"
	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/internal/shard"
	"github.com/Sakshi3027/raft-kv/proto/kvpb"
	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

// Group is one raft group and the state machine it drives. with placement
// (-replicas) a node only hosts some groups: for the rest Node is nil and
// Owners says who to send the client to.
type Group struct {
	Node   *raft.Node
	FSM    *kv.FSM
	Owners []string // node ids hosting this group, only needed when Node is nil
}

type Server struct {
	kvpb.UnimplementedKVServer

	groups []Group // index = group id

	hintsMu     sync.Mutex
	clientAddrs map[string]string // node id -> client api address, for leader hints
	timeout     time.Duration
	metrics     *metrics.Metrics // nil = not recorded
}

// New serves a single raft group
func New(node *raft.Node, fsm *kv.FSM, clientAddrs map[string]string) *Server {
	return NewSharded([]Group{{Node: node, FSM: fsm}}, clientAddrs)
}

// NewSharded serves several raft groups, keys spread over them by shard.For
func NewSharded(groups []Group, clientAddrs map[string]string) *Server {
	hints := make(map[string]string, len(clientAddrs)) // ours, SetMembers writes to it
	for id, addr := range clientAddrs {
		hints[id] = addr
	}
	return &Server{groups: groups, clientAddrs: hints, timeout: 2 * time.Second}
}

func (s *Server) groupFor(key string) Group {
	return s.groups[shard.For(key, len(s.groups))]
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

func (s *Server) leaderHint(g Group) string {
	if g.Node == nil { // not ours, point at a node that has it
		s.hintsMu.Lock()
		defer s.hintsMu.Unlock()
		for _, i := range rand.Perm(len(g.Owners)) {
			if addr := s.clientAddrs[g.Owners[i]]; addr != "" {
				return addr
			}
		}
		return ""
	}
	leader := g.Node.Status().Leader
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

// badKey turns a key the store can't hold into an error before it gets
// anywhere near the log
func badKey(key string) error {
	if err := kv.ValidKey(key); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	return nil
}

func (s *Server) Put(ctx context.Context, req *kvpb.PutRequest) (*kvpb.PutResponse, error) {
	if err := badKey(req.Key); err != nil {
		return nil, err
	}
	start := time.Now()
	g := s.groupFor(req.Key)
	st, err := s.write(ctx, g, &kvpb.Command{
		Op: kvpb.Command_PUT, Key: req.Key, Value: req.Value, ClientId: req.ClientId, Seq: req.Seq,
	})
	s.record("put", start, st, err)
	if err != nil {
		return nil, err
	}
	return &kvpb.PutResponse{Status: st, LeaderHint: s.hintIf(g, st)}, nil
}

func (s *Server) Delete(ctx context.Context, req *kvpb.DeleteRequest) (*kvpb.DeleteResponse, error) {
	if err := badKey(req.Key); err != nil {
		return nil, err
	}
	start := time.Now()
	g := s.groupFor(req.Key)
	st, err := s.write(ctx, g, &kvpb.Command{
		Op: kvpb.Command_DELETE, Key: req.Key, ClientId: req.ClientId, Seq: req.Seq,
	})
	s.record("delete", start, st, err)
	if err != nil {
		return nil, err
	}
	return &kvpb.DeleteResponse{Status: st, LeaderHint: s.hintIf(g, st)}, nil
}

func (s *Server) hintIf(g Group, st kvpb.Status) string {
	if st == kvpb.Status_NOT_LEADER {
		return s.leaderHint(g)
	}
	return ""
}

// write proposes cmd and waits for it to be applied
func (s *Server) write(ctx context.Context, g Group, cmd *kvpb.Command) (kvpb.Status, error) {
	if g.Node == nil {
		return kvpb.Status_NOT_LEADER, nil
	}
	b, err := kv.EncodeCommand(cmd)
	if err != nil {
		return 0, err
	}
	index, term, ok := g.Node.Propose(b)
	if !ok {
		return kvpb.Status_NOT_LEADER, nil
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	applied, err := g.FSM.WaitApplied(ctx, index)
	if err != nil {
		return kvpb.Status_TIMEOUT, nil
	}
	if applied == 0 { // was applied before we started waiting
		applied, _ = g.Node.CommittedTerm(index)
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
	if err := badKey(req.Key); err != nil {
		return nil, err
	}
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

	g := s.groupFor(req.Key)
	if g.Node == nil {
		return &kvpb.GetResponse{Status: kvpb.Status_NOT_LEADER, LeaderHint: s.leaderHint(g)}, nil
	}
	var readIndex uint64
	if req.AllowFollower {
		readIndex, err = g.Node.FollowerReadIndex(ctx)
		if err != nil {
			return &kvpb.GetResponse{Status: kvpb.Status_TIMEOUT}, nil
		}
	} else {
		readIndex, err = g.Node.ReadIndex(ctx)
	}
	if errors.Is(err, raft.ErrNotLeader) {
		return &kvpb.GetResponse{Status: kvpb.Status_NOT_LEADER, LeaderHint: s.leaderHint(g)}, nil
	}
	if err != nil {
		return &kvpb.GetResponse{Status: kvpb.Status_TIMEOUT}, nil
	}
	if _, err := g.FSM.WaitApplied(ctx, readIndex); err != nil {
		return &kvpb.GetResponse{Status: kvpb.Status_TIMEOUT}, nil
	}

	value, found, err := g.FSM.Store().Get(req.Key)
	if err != nil {
		return nil, err
	}
	return &kvpb.GetResponse{Status: kvpb.Status_OK, Value: value, Found: found}, nil
}
