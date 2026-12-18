// Command server runs one raft-kv node.
//
//	raft-kv -id n1 -raft-addr :7001 -client-addr :8001 \
//	  -peers n2=localhost:7002=localhost:8002,n3=localhost:7003=localhost:8003 \
//	  -data ./data/n1
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/Sakshi3027/raft-kv/internal/kv"
	"github.com/Sakshi3027/raft-kv/internal/raft"
	"github.com/Sakshi3027/raft-kv/internal/server"
	"github.com/Sakshi3027/raft-kv/internal/transport"
	"github.com/Sakshi3027/raft-kv/proto/kvpb"
)

func main() {
	id := flag.String("id", "", "node id")
	raftAddr := flag.String("raft-addr", ":7001", "listen address for raft rpcs")
	clientAddr := flag.String("client-addr", ":8001", "listen address for the client api")
	peersFlag := flag.String("peers", "", "comma separated id=raftaddr=clientaddr")
	dataDir := flag.String("data", "", "data dir (empty = in memory)")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil)).With("node", *id)
	if err := run(log, *id, *raftAddr, *clientAddr, *peersFlag, *dataDir); err != nil {
		log.Error("exiting", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger, id, raftAddr, clientAddr, peersFlag, dataDir string) error {
	if id == "" {
		return fmt.Errorf("-id is required")
	}
	raftAddrs, clientAddrs, err := parsePeers(peersFlag)
	if err != nil {
		return err
	}
	clientAddrs[id] = advertise(clientAddr)
	var peerIDs []string
	for p := range raftAddrs {
		peerIDs = append(peerIDs, p)
	}

	store, err := kv.Open(dataDir)
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer store.Close()

	trans := transport.NewClient(raftAddrs)
	defer trans.Close()
	node := raft.NewNode(raft.DefaultConfig(id, peerIDs), trans)
	fsm := kv.NewFSM(store)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		if err := fsm.Run(ctx, node.ApplyCh()); err != nil {
			log.Error("state machine stopped", "err", err)
			stop()
		}
	}()

	raftSrv := grpc.NewServer()
	transport.RegisterRaft(raftSrv, node)
	kvSrv := grpc.NewServer()
	kvpb.RegisterKVServer(kvSrv, server.New(node, fsm, clientAddrs))

	for addr, srv := range map[string]*grpc.Server{raftAddr: raftSrv, clientAddr: kvSrv} {
		lis, err := net.Listen("tcp", addr)
		if err != nil {
			return err
		}
		go srv.Serve(lis)
	}

	node.Start()
	log.Info("started", "raft", raftAddr, "client", clientAddr, "peers", peerIDs)
	go logChanges(ctx, log, node)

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
func advertise(addr string) string {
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
