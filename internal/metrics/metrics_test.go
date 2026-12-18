package metrics

import (
	"context"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Sakshi3027/raft-kv/internal/raft"
)

func TestMetricsEndpoint(t *testing.T) {
	node := raft.NewNode(raft.DefaultConfig("n1", nil), nil) // single node, elects itself
	node.Start()
	defer node.Stop()

	m := New("n1")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go m.Watch(ctx, node, 10*time.Millisecond)
	m.Observe("put", "ok", 3*time.Millisecond)

	srv := httptest.NewServer(m.Handler())
	defer srv.Close()

	deadline := time.Now().Add(2 * time.Second)
	for {
		resp, err := srv.Client().Get(srv.URL + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		out := string(body)
		if strings.Contains(out, `raft_is_leader{group="0",node="n1"} 1`) {
			for _, want := range []string{"raft_term", "raft_commit_index", `kv_requests_total{node="n1",op="put",status="ok"} 1`, "kv_request_duration_seconds_bucket"} {
				if !strings.Contains(out, want) {
					t.Fatalf("missing %s in:\n%s", want, out)
				}
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("never saw the node as leader:\n%s", out)
		}
		time.Sleep(20 * time.Millisecond)
	}

	resp, _ := srv.Client().Get(srv.URL + "/healthz")
	if resp.StatusCode != 200 {
		t.Fatalf("healthz = %d", resp.StatusCode)
	}
}
