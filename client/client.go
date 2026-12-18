// Package client talks to a raft-kv cluster. it finds the leader on its
// own (following NOT_LEADER hints) and retries on timeouts.
package client

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/Sakshi3027/raft-kv/internal/shard"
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

	mu         sync.Mutex
	leaders    map[int]string // raft group -> last address that answered as its leader
	lastLeader string
	shards     int // groups in the cluster, 0 until we've asked
	seq        uint64
	conns      map[string]*grpc.ClientConn
}

func New(addrs []string) *Client {
	b := make([]byte, 8)
	rand.Read(b)
	return &Client{
		addrs:          addrs,
		id:             hex.EncodeToString(b),
		AttemptTimeout: time.Second,
		conns:          map[string]*grpc.ClientConn{},
		leaders:        map[int]string{},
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
		// passthrough resolves the name on every connect, see internal/transport
		conn, err = grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		c.conns[addr] = conn
	}
	return kvpb.NewKVClient(conn), nil
}

// candidates: group's last known leader first, then everyone else
func (c *Client) candidates(group int) func() []string {
	return func() []string {
		c.mu.Lock()
		defer c.mu.Unlock()
		leader := c.leaders[group]
		out := []string{}
		if leader != "" {
			out = append(out, leader)
		}
		for _, a := range c.addrs {
			if a != leader {
				out = append(out, a)
			}
		}
		return out
	}
}

// groupOf finds the raft group that owns key. the first call asks the
// cluster how many groups it runs.
func (c *Client) groupOf(ctx context.Context, key string) int {
	c.mu.Lock()
	n := c.shards
	c.mu.Unlock()
	if n == 0 {
		n, _ = c.Shards(ctx)
	}
	return shard.For(key, n)
}

// Shards is how many raft groups the cluster splits keys over
func (c *Client) Shards(ctx context.Context) (int, error) {
	c.mu.Lock()
	n := c.shards
	c.mu.Unlock()
	if n > 0 {
		return n, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 2*c.AttemptTimeout)
	defer cancel()
	var got uint32
	_, err := c.membership(ctx, 0, func(ctx context.Context, cl kvpb.KVClient) (*kvpb.MembershipResponse, error) {
		r, err := cl.Members(ctx, &kvpb.MembersRequest{})
		if r != nil {
			got = r.Shards
		}
		return r, err
	})
	if err != nil {
		return 1, err // not cached, we'll ask again next time
	}
	if got == 0 {
		got = 1 // older server
	}
	c.mu.Lock()
	c.shards = int(got)
	c.mu.Unlock()
	return int(got), nil
}

func (c *Client) nextSeq() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	return c.seq
}

// do keeps trying until group's leader answers OK or ctx runs out
func (c *Client) do(ctx context.Context, group int, call func(context.Context, kvpb.KVClient) (kvpb.Status, string, error)) error {
	return c.doOn(ctx, c.candidates(group), group, call)
}

// anyNode is every address in random order, for follower reads
func (c *Client) anyNode() []string {
	out := append([]string(nil), c.addrs...)
	mrand.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out
}

// group is whose leader an OK teaches us about, -1 for follower reads where
// an OK doesn't mean leader
func (c *Client) doOn(ctx context.Context, order func() []string, group int, call func(context.Context, kvpb.KVClient) (kvpb.Status, string, error)) error {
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
				if status.Code(err) == codes.InvalidArgument {
					return err // no node will take this one, don't retry
				}
				if err != nil {
					break // node down or stuck, try the next one
				}
				switch st {
				case kvpb.Status_OK:
					if group >= 0 {
						c.mu.Lock()
						c.leaders[group] = addr
						c.lastLeader = addr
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
	return c.do(ctx, c.groupOf(ctx, key), func(ctx context.Context, cl kvpb.KVClient) (kvpb.Status, string, error) {
		r, err := cl.Put(ctx, req)
		if err != nil {
			return 0, "", err
		}
		return r.Status, r.LeaderHint, nil
	})
}

func (c *Client) Delete(ctx context.Context, key string) error {
	req := &kvpb.DeleteRequest{Key: key, ClientId: c.id, Seq: c.nextSeq()}
	return c.do(ctx, c.groupOf(ctx, key), func(ctx context.Context, cl kvpb.KVClient) (kvpb.Status, string, error) {
		r, err := cl.Delete(ctx, req)
		if err != nil {
			return 0, "", err
		}
		return r.Status, r.LeaderHint, nil
	})
}

func (c *Client) Get(ctx context.Context, key string) (value []byte, found bool, err error) {
	group := c.groupOf(ctx, key)
	order := c.candidates(group)
	if c.FollowerReads {
		order, group = c.anyNode, -1
	}
	err = c.doOn(ctx, order, group, func(ctx context.Context, cl kvpb.KVClient) (kvpb.Status, string, error) {
		r, err := cl.Get(ctx, &kvpb.GetRequest{Key: key, AllowFollower: c.FollowerReads})
		if err != nil {
			return 0, "", err
		}
		value, found = r.Value, r.Found
		return r.Status, r.LeaderHint, nil
	})
	return value, found, err
}

// Leader is the last address that answered as a leader, for display
func (c *Client) Leader() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastLeader
}

// AddNode adds a node to every raft group (start it with -join first).
// groups change one after another, adding a node that's already in a
// group is a no-op, so running it again after a failure is safe.
func (c *Client) AddNode(ctx context.Context, n *kvpb.NodeInfo) ([]*kvpb.NodeInfo, error) {
	return c.eachGroup(ctx, func(g int) ([]*kvpb.NodeInfo, error) {
		return c.membership(ctx, g, func(ctx context.Context, cl kvpb.KVClient) (*kvpb.MembershipResponse, error) {
			return cl.AddNode(ctx, &kvpb.AddNodeRequest{Node: n, Group: uint32(g)})
		})
	})
}

// RemoveNode removes a node from every raft group
func (c *Client) RemoveNode(ctx context.Context, id string) ([]*kvpb.NodeInfo, error) {
	return c.eachGroup(ctx, func(g int) ([]*kvpb.NodeInfo, error) {
		nodes, err := c.membership(ctx, g, func(ctx context.Context, cl kvpb.KVClient) (*kvpb.MembershipResponse, error) {
			return cl.RemoveNode(ctx, &kvpb.RemoveNodeRequest{Id: id, Group: uint32(g)})
		})
		if g > 0 && err != nil && err.Error() == "no such member" {
			err = nil // already gone from this group, from an earlier attempt
		}
		return nodes, err
	})
}

func (c *Client) eachGroup(ctx context.Context, f func(g int) ([]*kvpb.NodeInfo, error)) ([]*kvpb.NodeInfo, error) {
	n, err := c.Shards(ctx)
	if err != nil {
		return nil, err
	}
	var first []*kvpb.NodeInfo
	for g := 0; g < n; g++ {
		nodes, err := f(g)
		if err != nil {
			if n > 1 {
				return nil, fmt.Errorf("group %d: %w", g, err)
			}
			return nil, err
		}
		if g == 0 {
			first = nodes
		}
	}
	return first, nil
}

// Members asks any node, it doesn't have to be the leader. the leader
// returned is group 0's.
func (c *Client) Members(ctx context.Context) ([]*kvpb.NodeInfo, string, error) {
	return c.MembersOf(ctx, 0)
}

// MembersOf is Members for one raft group
func (c *Client) MembersOf(ctx context.Context, group int) ([]*kvpb.NodeInfo, string, error) {
	var leader string
	nodes, err := c.membership(ctx, group, func(ctx context.Context, cl kvpb.KVClient) (*kvpb.MembershipResponse, error) {
		r, err := cl.Members(ctx, &kvpb.MembersRequest{Group: uint32(group)})
		if r != nil {
			leader = r.Leader
		}
		return r, err
	})
	return nodes, leader, err
}

func (c *Client) membership(ctx context.Context, group int, call func(context.Context, kvpb.KVClient) (*kvpb.MembershipResponse, error)) ([]*kvpb.NodeInfo, error) {
	var nodes []*kvpb.NodeInfo
	var changeErr error
	err := c.do(ctx, group, func(ctx context.Context, cl kvpb.KVClient) (kvpb.Status, string, error) {
		r, err := call(ctx, cl)
		if err != nil {
			return 0, "", err
		}
		nodes = r.Nodes
		if r.Error != "" {
			changeErr = errors.New(r.Error)
		}
		if r.Shards > 0 {
			c.mu.Lock()
			c.shards = int(r.Shards)
			c.mu.Unlock()
		}
		return r.Status, r.LeaderHint, nil
	})
	if err != nil {
		return nil, err
	}
	return nodes, changeErr
}
