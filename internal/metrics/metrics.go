// Package metrics exposes node state and request stats for prometheus.
package metrics

import (
	"context"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/Sakshi3027/raft-kv/internal/raft"
)

// Metrics has its own registry so tests can make as many as they want
type Metrics struct {
	Registry *prometheus.Registry

	term        prometheus.Gauge
	isLeader    prometheus.Gauge
	commitIndex prometheus.Gauge
	lastIndex   prometheus.Gauge
	snapIndex   prometheus.Gauge
	elections   prometheus.Counter

	Requests *prometheus.CounterVec   // op, status
	Latency  *prometheus.HistogramVec // op
}

func New(nodeID string) *Metrics {
	labels := prometheus.Labels{"node": nodeID}
	g := func(name, help string) prometheus.Gauge {
		return prometheus.NewGauge(prometheus.GaugeOpts{Name: name, Help: help, ConstLabels: labels})
	}
	m := &Metrics{
		Registry:    prometheus.NewRegistry(),
		term:        g("raft_term", "current raft term"),
		isLeader:    g("raft_is_leader", "1 if this node is the leader"),
		commitIndex: g("raft_commit_index", "highest committed log index"),
		lastIndex:   g("raft_last_index", "last index in the log"),
		snapIndex:   g("raft_snapshot_index", "last index covered by the snapshot"),
		elections: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "raft_term_changes_total", Help: "times this node moved to a new term", ConstLabels: labels,
		}),
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "kv_requests_total", Help: "client requests by op and status", ConstLabels: labels,
		}, []string{"op", "status"}),
		Latency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:        "kv_request_duration_seconds",
			Help:        "client request latency",
			ConstLabels: labels,
			Buckets:     prometheus.ExponentialBuckets(0.0005, 2, 14), // 0.5ms .. ~4s
		}, []string{"op"}),
	}
	m.Registry.MustRegister(m.term, m.isLeader, m.commitIndex, m.lastIndex, m.snapIndex,
		m.elections, m.Requests, m.Latency)
	return m
}

// Observe records one finished request
func (m *Metrics) Observe(op, status string, d time.Duration) {
	if m == nil {
		return
	}
	m.Requests.WithLabelValues(op, status).Inc()
	m.Latency.WithLabelValues(op).Observe(d.Seconds())
}

// Watch samples node status until ctx is done. raft state changes a lot
// less often than requests, polling is simpler than hooks inside raft.
func (m *Metrics) Watch(ctx context.Context, node *raft.Node, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	var lastTerm uint64
	for {
		s := node.Status()
		if s.Term > lastTerm {
			if lastTerm != 0 {
				m.elections.Add(float64(s.Term - lastTerm))
			}
			lastTerm = s.Term
		}
		m.term.Set(float64(s.Term))
		if s.State == raft.Leader {
			m.isLeader.Set(1)
		} else {
			m.isLeader.Set(0)
		}
		m.commitIndex.Set(float64(s.CommitIndex))
		m.lastIndex.Set(float64(s.LastIndex))
		m.snapIndex.Set(float64(s.SnapIndex))

		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Handler serves /metrics and /healthz
func (m *Metrics) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("ok\n"))
	})
	return mux
}
