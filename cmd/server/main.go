// Command server runs one raft-kv node.
//
//	raft-kv -id n1 -raft-addr :7001 -client-addr :8001 \
//	  -peers n2=localhost:7002=localhost:8002,n3=localhost:7003=localhost:8003 \
//	  -data ./data/n1
//
// to add a node to a running cluster, start it with -join and then run
// raftctl add-node <id> <raft addr> <client addr> against the cluster.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/Sakshi3027/raft-kv/internal/kv"
	"github.com/Sakshi3027/raft-kv/internal/metrics"
	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/internal/server"
	"github.com/Sakshi3027/raft-kv/internal/shard"
	"github.com/Sakshi3027/raft-kv/internal/storage"
	"github.com/Sakshi3027/raft-kv/internal/transport"
	"github.com/Sakshi3027/raft-kv/proto/kvpb"
	"github.com/Sakshi3027/raft-kv/proto/raftpb"
)

func main() {
	id := flag.String("id", "", "node id")
	raftAddr := flag.String("raft-addr", ":7001", "listen address for raft rpcs")
	clientAddr := flag.String("client-addr", ":8001", "listen address for the client api")
	peersFlag := flag.String("peers", "", "comma separated id=raftaddr=clientaddr")
	dataDir := flag.String("data", "", "data dir (empty = in memory)")
	snapEvery := flag.Uint64("snapshot-every", 1000, "snapshot after this many applied entries, 0 = never")
	metricsAddr := flag.String("metrics-addr", ":9001", "listen address for /metrics and /healthz, empty = off")
	advertise := flag.String("advertise-client", "", "client address to hand out in leader hints (default: -client-addr)")
	advertiseRaft := flag.String("advertise-raft", "", "raft address other nodes should dial (default: -raft-addr)")
	join := flag.Bool("join", false, "start empty and wait to be added with raftctl add-node")
	shards := flag.Int("shards", 1, "raft groups to split the keyspace over, every node must use the same number")
	replicas := flag.Int("replicas", 0, "nodes per raft group, 0 = every node hosts every group. same on every node")
	leaseReads := flag.Bool("lease-reads", false, "leader answers reads off its lease, no heartbeat round (assumes clocks don't drift much)")
	flag.Parse()
	if *advertise == "" {
		*advertise = advertiseAddr(*clientAddr)
	}
	if *advertiseRaft == "" {
		*advertiseRaft = advertiseAddr(*raftAddr)
	}

	log := slog.New(slog.NewTextHandler(os.Stderr, nil)).With("node", *id)
	o := options{
		id: *id, raftAddr: *raftAddr, clientAddr: *clientAddr, advertise: *advertise,
		advertiseRaft: *advertiseRaft, peers: *peersFlag, dataDir: *dataDir,
		snapEvery: *snapEvery, metricsAddr: *metricsAddr, join: *join, leaseReads: *leaseReads, shards: *shards, replicas: *replicas,
	}
	if err := run(log, o); err != nil {
		log.Error("exiting", "err", err)
		os.Exit(1)
	}
}

type options struct {
	id, raftAddr, clientAddr, advertise, advertiseRaft string
	peers, dataDir, metricsAddr                        string
	snapEvery                                          uint64
	join                                               bool
	leaseReads                                         bool
	shards, replicas                                   int
}

func run(log *slog.Logger, o options) error {
	id, raftAddr, clientAddr, dataDir := o.id, o.raftAddr, o.clientAddr, o.dataDir
	if id == "" {
		return fmt.Errorf("-id is required")
	}
	raftAddrs, clientAddrs, err := parsePeers(o.peers)
	if err != nil {
		return err
	}
	clientAddrs[id] = o.advertise
	// our own raft address ends up in the replicated config the first time
	// membership changes. if it says localhost while peers live elsewhere,
	// every other node would dial itself when it tries to reach us.
	if isLoopback(o.advertiseRaft) {
		for p, addr := range raftAddrs {
			if !isLoopback(addr) {
				return fmt.Errorf("-advertise-raft is %s but peer %s is at %s, set -advertise-raft to an address the peers can reach", o.advertiseRaft, p, addr)
			}
		}
	}
	var peerIDs []string
	members := []*raftpb.Member{{Id: id, RaftAddr: o.advertiseRaft, ClientAddr: o.advertise}}
	for p := range raftAddrs {
		peerIDs = append(peerIDs, p)
		members = append(members, &raftpb.Member{Id: p, RaftAddr: raftAddrs[p], ClientAddr: clientAddrs[p]})
	}

	if o.shards < 1 {
		o.shards = 1
	}
	if err := checkShards(dataDir, o.shards); err != nil {
		return err
	}

	trans := transport.NewClient(raftAddrs)
	defer trans.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// one raft group per shard. they share the process, the grpc servers and
	// the connections to peers, everything else (log, storage, state machine,
	// leader) is their own.
	var groups []server.Group
	var srv *server.Server
	var fsmWG sync.WaitGroup
	var started []*raft.Node
	var closers []func() error
	// shutdown order matters: raft stops, state machines finish applying,
	// and only then do the stores close under them
	defer func() {
		for _, n := range started {
			n.Stop()
		}
		stop()
		fsmWG.Wait()
		for i := len(closers) - 1; i >= 0; i-- {
			closers[i]()
		}
	}()
	allIDs := append([]string{id}, peerIDs...)
	for g := 0; g < o.shards; g++ {
		owners := shard.Place(allIDs, g, o.replicas)
		if !slices.Contains(owners, id) {
			groups = append(groups, server.Group{Owners: owners}) // lives on other nodes
			continue
		}
		var gPeers []string
		var gMembers []*raftpb.Member
		for _, m := range members {
			if slices.Contains(owners, m.Id) {
				gMembers = append(gMembers, m)
				if m.Id != id {
					gPeers = append(gPeers, m.Id)
				}
			}
		}
		raftDir, kvDir := groupDirs(dataDir, g, o.shards)
		raftStore, err := storage.Open(raftDir)
		if err != nil {
			return fmt.Errorf("open raft storage: %w", err)
		}
		closers = append(closers, raftStore.Close)
		store, err := kv.Open(kvDir)
		if err != nil {
			return fmt.Errorf("open store: %w", err)
		}
		closers = append(closers, store.Close)
		// the kv store gets rebuilt from the latest snapshot + the log on every
		// start. keeping it around would mean replaying entries on top of state
		// that already has them, which isn't safe for deletes.
		if err := store.Reset(); err != nil {
			return err
		}

		cfg := raft.DefaultConfig(id, gPeers)
		cfg.Group = uint32(g)
		cfg.Storage = raftStore
		cfg.Members = gMembers
		cfg.Join = o.join
		cfg.LeaseReads = o.leaseReads
		cfg.OnMembership = func(ms []*raftpb.Member) {
			trans.SetGroupPeers(uint32(g), ms, id)
			if srv != nil {
				srv.SetMembers(ms)
			}
		}
		node := raft.NewNode(cfg, trans)
		fsm := kv.NewFSM(store)
		fsm.EnableSnapshots(node, o.snapEvery)
		fsmWG.Add(1)
		go func() {
			defer fsmWG.Done()
			if err := fsm.Run(ctx, node.ApplyCh()); err != nil {
				log.Error("state machine stopped", "group", g, "err", err)
				stop()
			}
		}()
		groups = append(groups, server.Group{Node: node, FSM: fsm})
	}

	raftSrv := grpc.NewServer()
	nodes := make([]*raft.Node, len(groups))
	for i, g := range groups {
		nodes[i] = g.Node
	}
	transport.RegisterRaft(raftSrv, nodes...)
	kvSrv := grpc.NewServer()
	m := metrics.New(id)
	srv = server.NewSharded(groups, clientAddrs).WithMetrics(m)
	kvpb.RegisterKVServer(kvSrv, srv)

	for addr, srv := range map[string]*grpc.Server{raftAddr: raftSrv, clientAddr: kvSrv} {
		lis, err := net.Listen("tcp", addr)
		if err != nil {
			return err
		}
		go srv.Serve(lis)
	}

	hosted := 0
	for g, node := range nodes {
		if node == nil {
			continue
		}
		hosted++
		if err := node.Start(); err != nil {
			return err
		}
		started = append(started, node)
		glog := log
		if len(nodes) > 1 {
			glog = log.With("group", g)
		}
		st := node.Status()
		glog.Info("started", "raft", raftAddr, "client", clientAddr, "peers", peerIDs,
			"term", st.Term, "last_index", st.LastIndex, "snapshot", st.SnapIndex)
		go logChanges(ctx, glog, node)
		if o.metricsAddr != "" {
			go m.WatchGroup(ctx, g, node, 250*time.Millisecond)
		}
	}

	if o.shards > 1 {
		log.Info("raft groups", "hosted", hosted, "total", o.shards, "replicas", o.replicas)
	}

	if metricsAddr := o.metricsAddr; metricsAddr != "" {
		msrv := &http.Server{Addr: metricsAddr, Handler: m.Handler()}
		go func() {
			if err := msrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Error("metrics server", "err", err)
			}
		}()
		defer msrv.Close()
	}

	<-ctx.Done()
	log.Info("shutting down")
	done := make(chan struct{})
	go func() {
		kvSrv.GracefulStop()
		raftSrv.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		kvSrv.Stop()
		raftSrv.Stop()
	}
	return nil // deferred: nodes stop, state machines finish, stores close
}

// groupDirs keeps the old layout for a single group, so existing data dirs
// still work, and gives each group its own subdir otherwise
func groupDirs(dataDir string, g, shards int) (raftDir, kvDir string) {
	if dataDir == "" {
		return "", ""
	}
	if shards == 1 {
		return filepath.Join(dataDir, "raft"), filepath.Join(dataDir, "kv")
	}
	dir := filepath.Join(dataDir, fmt.Sprintf("group-%d", g))
	return filepath.Join(dir, "raft"), filepath.Join(dir, "kv")
}

// checkShards remembers the shard count in the data dir. restarting with a
// different count would send keys to groups that never had them.
func checkShards(dataDir string, shards int) error {
	if dataDir == "" {
		return nil
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return err
	}
	path := filepath.Join(dataDir, "shards")
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		if _, err := os.Stat(filepath.Join(dataDir, "raft")); err == nil && shards != 1 {
			return fmt.Errorf("%s has data from a single group cluster, can't start it with -shards %d", dataDir, shards)
		}
		return os.WriteFile(path, []byte(strconv.Itoa(shards)+"\n"), 0o644)
	}
	if err != nil {
		return err
	}
	if have, _ := strconv.Atoi(strings.TrimSpace(string(b))); have != shards {
		return fmt.Errorf("%s was created with -shards %d, can't start it with -shards %d (resharding isn't supported)", dataDir, have, shards)
	}
	return nil
}

// parsePeers turns "n2=a:7002=a:8002,n3=..." into two id->addr maps
func parsePeers(s string) (raftAddrs, clientAddrs map[string]string, err error) {
	raftAddrs, clientAddrs = map[string]string{}, map[string]string{}
	if s == "" {
		return raftAddrs, clientAddrs, nil
	}
	for _, p := range strings.Split(s, ",") {
		parts := strings.Split(strings.TrimSpace(p), "=")
		if len(parts) != 3 {
			return nil, nil, fmt.Errorf("bad peer %q, want id=raftaddr=clientaddr", p)
		}
		raftAddrs[parts[0]] = parts[1]
		clientAddrs[parts[0]] = parts[2]
	}
	return raftAddrs, clientAddrs, nil
}

// ":8001" isn't something a client can dial from elsewhere, use localhost
func isLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func advertiseAddr(addr string) string {
	if strings.HasPrefix(addr, ":") {
		return "localhost" + addr
	}
	return addr
}

// logChanges prints when this node's role or term changes
func logChanges(ctx context.Context, log *slog.Logger, node *raft.Node) {
	var last raft.Status
	t := time.NewTicker(50 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		s := node.Status()
		if s.State != last.State || s.Term != last.Term || s.Leader != last.Leader {
			log.Info("state", "role", s.State.String(), "term", s.Term, "leader", s.Leader)
			last = s
		}
	}
}
