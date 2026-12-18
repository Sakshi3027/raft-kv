package main

import (
	"log/slog"
	"strings"
	"testing"
)

func TestParsePeers(t *testing.T) {
	r, c, err := parsePeers("n2=a:7002=a:8002, n3=b:7003=b:8003")
	if err != nil {
		t.Fatal(err)
	}
	if r["n2"] != "a:7002" || c["n3"] != "b:8003" || len(r) != 2 {
		t.Fatalf("got %v %v", r, c)
	}
	if _, _, err := parsePeers("n2=a:7002"); err == nil {
		t.Fatal("expected error for missing client addr")
	}
}

func TestLocalhostAdvertiseWithRemotePeers(t *testing.T) {
	err := run(slog.New(slog.DiscardHandler), options{
		id: "n1", raftAddr: ":0", clientAddr: ":0", advertise: "localhost:8001", advertiseRaft: "localhost:7000",
		peers: "n2=10.0.0.2:7000=10.0.0.2:8000",
	})
	if err == nil || !strings.Contains(err.Error(), "-advertise-raft") {
		t.Fatalf("want an -advertise-raft error, got %v", err)
	}
}

func TestShardCountIsSticky(t *testing.T) {
	dir := t.TempDir()
	if err := checkShards(dir, 4); err != nil {
		t.Fatal(err)
	}
	if err := checkShards(dir, 4); err != nil {
		t.Fatalf("same count again: %v", err)
	}
	if err := checkShards(dir, 8); err == nil {
		t.Fatal("restarting with a different shard count should fail")
	}
}
