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
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/Sakshi3027/raft-kv/internal/kv"
	"github.com/Sakshi3027/raft-kv/internal/metrics"
	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/internal/server"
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
		snapEvery: *snapEvery, metricsAddr: *metricsAddr, join: *join, leaseReads: *leaseReads,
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

	raftDir, kvDir := "", ""
	if dataDir != "" {
		raftDir, kvDir = filepath.Join(dataDir, "raft"), filepath.Join(dataDir, "kv")
	}
	raftStore, err := storage.Open(raftDir)
	if err != nil {
		return fmt.Errorf("open raft storage: %w", err)
	}
	defer raftStore.Close()

	store, err := kv.Open(kvDir)
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer store.Close()
	// the kv store gets rebuilt from the latest snapshot + the log on every
	// start. keeping it around would mean replaying entries on top of state
	// that already has them, which isn't safe for deletes.
	if err := store.Reset(); err != nil {
		return err
	}

	trans := transport.NewClient(raftAddrs)
	defer trans.Close()
	cfg := raft.DefaultConfig(id, peerIDs)
	cfg.Storage = raftStore
	cfg.Members = members
	cfg.Join = o.join
	cfg.LeaseReads = o.leaseReads
	var srv *server.Server
	cfg.OnMembership = func(ms []*raftpb.Member) {
		trans.SetPeers(ms, id)
		if srv != nil {
			srv.SetMembers(ms)
		}
	}
	node := raft.NewNode(cfg, trans)
	fsm := kv.NewFSM(store)
	fsm.EnableSnapshots(node, o.snapEvery)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	fsmDone := make(chan struct{})
	defer func() { stop(); <-fsmDone }() // runs before store.Close
	go func() {
		defer close(fsmDone)
		if err := fsm.Run(ctx, node.ApplyCh()); err != nil {
			log.Error("state machine stopped", "err", err)
			stop()
		}
	}()

	raftSrv := grpc.NewServer()
	transport.RegisterRaft(raftSrv, node)
	kvSrv := grpc.NewServer()
	m := metrics.New(id)
	srv = server.New(node, fsm, clientAddrs).WithMetrics(m)
	kvpb.RegisterKVServer(kvSrv, srv)

	for addr, srv := range map[string]*grpc.Server{raftAddr: raftSrv, clientAddr: kvSrv} {
		lis, err := net.Listen("tcp", addr)
		if err != nil {
			return err
		}
		go srv.Serve(lis)
	}

	if err := node.Start(); err != nil {
		return err
	}
	st := node.Status()
	log.Info("started", "raft", raftAddr, "client", clientAddr, "peers", peerIDs,
		"term", st.Term, "last_index", st.LastIndex, "snapshot", st.SnapIndex)
	go logChanges(ctx, log, node)

	if metricsAddr := o.metricsAddr; metricsAddr != "" {
		go m.Watch(ctx, node, 250*time.Millisecond)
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
	node.Stop()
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
