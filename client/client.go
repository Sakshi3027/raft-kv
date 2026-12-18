// Package client talks to a raft-kv cluster. it finds the leader on its
// own (following NOT_LEADER hints) and retries on timeouts.
package client

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	mrand "math/rand/v2"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Sakshi3027/raft-kv/proto/kvpb"
)

var ErrNoLeader = errors.New("couldn't reach a leader")

type Client struct {
	addrs []string
	id    string // random, used with seq so retried writes apply once

	// how long to wait on one node before trying another. a leader that got
	// partitioned off just hangs on writes, so this is what gets us unstuck.
	AttemptTimeout time.Duration

	// FollowerReads sends each Get to a random node and lets it answer
	// (still linearizable, the follower checks with the leader first).
	// spreads read load instead of putting it all on the leader.
	FollowerReads bool

	mu     sync.Mutex
	leader string
	seq    uint64
	conns  map[string]*grpc.ClientConn
}

func New(addrs []string) *Client {
	b := make([]byte, 8)
	rand.Read(b)
	return &Client{
		addrs:          addrs,
		id:             hex.EncodeToString(b),
		AttemptTimeout: time.Second,
		conns:          map[string]*grpc.ClientConn{},
	}
}

func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, conn := range c.conns {
		conn.Close()
	}
}

func (c *Client) kv(addr string) (kvpb.KVClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	conn, ok := c.conns[addr]
	if !ok {
		var err error
		conn, err = grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		c.conns[addr] = conn
	}
	return kvpb.NewKVClient(conn), nil
}

// candidates: last known leader first, then everyone else
func (c *Client) candidates() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := []string{}
	if c.leader != "" {
		out = append(out, c.leader)
	}
	for _, a := range c.addrs {
		if a != c.leader {
			out = append(out, a)
		}
	}
	return out
}

func (c *Client) nextSeq() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	return c.seq
}

// do keeps trying until a node answers OK or ctx runs out
func (c *Client) do(ctx context.Context, call func(context.Context, kvpb.KVClient) (kvpb.Status, string, error)) error {
	return c.doOn(ctx, c.candidates, true, call)
}

// anyNode is every address in random order, for follower reads
func (c *Client) anyNode() []string {
	out := append([]string(nil), c.addrs...)
	mrand.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out
}

// learnLeader=false for follower reads, where an OK doesn't mean leader
func (c *Client) doOn(ctx context.Context, order func() []string, learnLeader bool, call func(context.Context, kvpb.KVClient) (kvpb.Status, string, error)) error {
	backoff := 20 * time.Millisecond
	for {
		for _, addr := range order() {
			for addr != "" {
				cl, err := c.kv(addr)
				if err != nil {
					break
				}
				rctx, cancel := context.WithTimeout(ctx, c.AttemptTimeout)
				st, hint, err := call(rctx, cl)
				cancel()
				if err != nil {
					break // node down or stuck, try the next one
				}
				switch st {
				case kvpb.Status_OK:
					if learnLeader {
						c.mu.Lock()
						c.leader = addr
						c.mu.Unlock()
					}
					return nil
				case kvpb.Status_NOT_LEADER:
					if hint == addr {
						hint = ""
					}
					addr = hint // follow the hint if there is one
					continue
				}
				break // TIMEOUT, go around again
			}
		}
		select {
		case <-ctx.Done():
			return ErrNoLeader
		case <-time.After(backoff):
		}
		if backoff < 500*time.Millisecond {
			backoff *= 2
		}
	}
}

func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	req := &kvpb.PutRequest{Key: key, Value: value, ClientId: c.id, Seq: c.nextSeq()}
	return c.do(ctx, func(ctx context.Context, cl kvpb.KVClient) (kvpb.Status, string, error) {
		r, err := cl.Put(ctx, req)
		if err != nil {
			return 0, "", err
		}
		return r.Status, r.LeaderHint, nil
	})
}

func (c *Client) Delete(ctx context.Context, key string) error {
	req := &kvpb.DeleteRequest{Key: key, ClientId: c.id, Seq: c.nextSeq()}
	return c.do(ctx, func(ctx context.Context, cl kvpb.KVClient) (kvpb.Status, string, error) {
		r, err := cl.Delete(ctx, req)
		if err != nil {
			return 0, "", err
		}
		return r.Status, r.LeaderHint, nil
	})
}

func (c *Client) Get(ctx context.Context, key string) (value []byte, found bool, err error) {
	order := c.candidates
	if c.FollowerReads {
		order = c.anyNode
	}
	err = c.doOn(ctx, order, !c.FollowerReads, func(ctx context.Context, cl kvpb.KVClient) (kvpb.Status, string, error) {
		r, err := cl.Get(ctx, &kvpb.GetRequest{Key: key, AllowFollower: c.FollowerReads})
		if err != nil {
			return 0, "", err
		}
		value, found = r.Value, r.Found
		return r.Status, r.LeaderHint, nil
	})
	return value, found, err
}

// Leader is the last address that answered as leader, for display
func (c *Client) Leader() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.leader
}

// AddNode adds a node to the cluster (start it with -join first)
func (c *Client) AddNode(ctx context.Context, n *kvpb.NodeInfo) ([]*kvpb.NodeInfo, error) {
	return c.membership(ctx, func(ctx context.Context, cl kvpb.KVClient) (*kvpb.MembershipResponse, error) {
		return cl.AddNode(ctx, &kvpb.AddNodeRequest{Node: n})
	})
}

func (c *Client) RemoveNode(ctx context.Context, id string) ([]*kvpb.NodeInfo, error) {
	return c.membership(ctx, func(ctx context.Context, cl kvpb.KVClient) (*kvpb.MembershipResponse, error) {
		return cl.RemoveNode(ctx, &kvpb.RemoveNodeRequest{Id: id})
	})
}

// Members asks any node, it doesn't have to be the leader
func (c *Client) Members(ctx context.Context) ([]*kvpb.NodeInfo, string, error) {
	var leader string
	nodes, err := c.membership(ctx, func(ctx context.Context, cl kvpb.KVClient) (*kvpb.MembershipResponse, error) {
		r, err := cl.Members(ctx, &kvpb.MembersRequest{})
		if r != nil {
			leader = r.Leader
		}
		return r, err
	})
	return nodes, leader, err
}

func (c *Client) membership(ctx context.Context, call func(context.Context, kvpb.KVClient) (*kvpb.MembershipResponse, error)) ([]*kvpb.NodeInfo, error) {
	var nodes []*kvpb.NodeInfo
	var changeErr error
	err := c.do(ctx, func(ctx context.Context, cl kvpb.KVClient) (kvpb.Status, string, error) {
		r, err := call(ctx, cl)
		if err != nil {
			return 0, "", err
		}
		nodes = r.Nodes
		if r.Error != "" {
			changeErr = errors.New(r.Error)
		}
		return r.Status, r.LeaderHint, nil
	})
	if err != nil {
		return nil, err
	}
	return nodes, changeErr
}
