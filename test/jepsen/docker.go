//go:build jepsen

// Package jepsen runs raft-kv as real processes in docker containers and
// breaks things the way they break in production: kill -9, SIGSTOP, iptables
// rules that cut links, and tc netem for slow networks.
package jepsen

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const image = "raft-kv:jepsen"

// Cluster is a docker compose project with one container per node
type Cluster struct {
	t       *testing.T
	project string
	file    string
	IDs     []string
	ip      map[string]string // id -> address on the cluster network
	port    map[string]int    // id -> client port published on the host
}

type Options struct {
	Nodes      int
	LeaseReads bool
	Shards     int // raft groups per node, 0 = 1
}

// Up writes a compose file for the options and starts it
func Up(t *testing.T, o Options) *Cluster {
	c := &Cluster{
		t:       t,
		project: fmt.Sprintf("raftjepsen%d", os.Getpid()),
		ip:      map[string]string{},
		port:    map[string]int{},
	}
	for i := 1; i <= o.Nodes; i++ {
		id := fmt.Sprintf("n%d", i)
		c.IDs = append(c.IDs, id)
		c.ip[id] = fmt.Sprintf("172.28.0.%d", 10+i)
		c.port[id] = 18000 + i
	}

	var b strings.Builder
	b.WriteString("services:\n")
	for _, id := range c.IDs {
		var peers []string
		for _, p := range c.IDs {
			if p != id {
				peers = append(peers, fmt.Sprintf("%s=%s:7000=localhost:%d", p, c.ip[p], c.port[p]))
			}
		}
		cmd := []string{"-id", id, "-advertise-raft", c.ip[id] + ":7000",
			"-advertise-client", fmt.Sprintf("localhost:%d", c.port[id]),
			"-peers", strings.Join(peers, ",")}
		if o.LeaseReads {
			cmd = append(cmd, "-lease-reads")
		}
		if o.Shards > 1 {
			cmd = append(cmd, "-shards", fmt.Sprint(o.Shards))
		}
		fmt.Fprintf(&b, "  %s:\n    image: %s\n    container_name: %s-%s\n", id, image, c.project, id)
		fmt.Fprintf(&b, "    cap_add: [NET_ADMIN]\n")
		fmt.Fprintf(&b, "    command: [%s]\n", quoteAll(cmd))
		fmt.Fprintf(&b, "    ports: [\"%d:8000\"]\n", c.port[id])
		fmt.Fprintf(&b, "    networks:\n      raft:\n        ipv4_address: %s\n", c.ip[id])
	}
	b.WriteString("networks:\n  raft:\n    ipam:\n      config:\n        - subnet: 172.28.0.0/24\n")

	dir := t.TempDir()
	c.file = filepath.Join(dir, "compose.yml")
	if err := os.WriteFile(c.file, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.down)
	c.compose("up", "-d")
	return c
}

func quoteAll(args []string) string {
	q := make([]string, len(args))
	for i, a := range args {
		q[i] = fmt.Sprintf("%q", a)
	}
	return strings.Join(q, ", ")
}

func (c *Cluster) down() {
	if os.Getenv("JEPSEN_KEEP") != "" {
		c.t.Logf("leaving the cluster up, stop it with: docker compose -p %s -f %s down -v", c.project, c.file)
		return
	}
	c.run("docker", "compose", "-p", c.project, "-f", c.file, "down", "-v", "-t", "1")
}

func (c *Cluster) compose(args ...string) {
	if out, err := c.run("docker", append([]string{"compose", "-p", c.project, "-f", c.file}, args...)...); err != nil {
		c.t.Fatalf("docker compose %v: %v\n%s", args, err, out)
	}
}

func (c *Cluster) run(name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var out bytes.Buffer
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	return out.String(), err
}

func (c *Cluster) container(id string) string { return c.project + "-" + id }

// exec runs a command inside a node's container
func (c *Cluster) exec(id string, args ...string) error {
	out, err := c.run("docker", append([]string{"exec", c.container(id)}, args...)...)
	if err != nil {
		return fmt.Errorf("%s: %v: %s", id, err, strings.TrimSpace(out))
	}
	return nil
}

// ClientAddrs are the host side addresses of every node's client api
func (c *Cluster) ClientAddrs() []string {
	var out []string
	for _, id := range c.IDs {
		out = append(out, fmt.Sprintf("localhost:%d", c.port[id]))
	}
	return out
}

// Partition cuts every link between a node in side a and a node in side b,
// in both directions, with iptables on both ends. clients on the host can
// still reach everyone, which is the interesting case: a cut off leader still
// gets requests.
func (c *Cluster) Partition(a, b []string) error {
	for _, x := range a {
		for _, y := range b {
			for _, pair := range [][2]string{{x, y}, {y, x}} {
				from, to := pair[0], pair[1]
				if err := c.exec(from, "iptables", "-A", "INPUT", "-s", c.ip[to], "-j", "DROP"); err != nil {
					return err
				}
				if err := c.exec(from, "iptables", "-A", "OUTPUT", "-d", c.ip[to], "-j", "DROP"); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// Slow adds latency and jitter to everything a node sends
func (c *Cluster) Slow(id string, delay, jitter time.Duration) error {
	return c.exec(id, "tc", "qdisc", "replace", "dev", "eth0", "root", "netem",
		"delay", delay.String(), jitter.String())
}

// Heal removes every iptables rule and netem qdisc. stopped or paused nodes
// are skipped, they come back clean anyway or get healed next time.
func (c *Cluster) Heal() {
	for _, id := range c.IDs {
		c.exec(id, "iptables", "-F")
		c.exec(id, "tc", "qdisc", "del", "dev", "eth0", "root")
	}
}

// Kill sends SIGKILL, no shutdown hooks run. the container keeps its
// filesystem so Start brings the node back with whatever reached disk.
func (c *Cluster) Kill(id string) error {
	_, err := c.run("docker", "kill", "-s", "KILL", c.container(id))
	return err
}

func (c *Cluster) Start(id string) error {
	_, err := c.run("docker", "start", c.container(id))
	return err
}

// Pause freezes every process in the container (cgroup freezer, like
// SIGSTOP). a paused leader wakes up still thinking it's the leader, which
// is exactly what leases have to survive.
func (c *Cluster) Pause(id string) error {
	_, err := c.run("docker", "pause", c.container(id))
	return err
}

func (c *Cluster) Unpause(id string) error {
	_, err := c.run("docker", "unpause", c.container(id))
	return err
}

// Logs returns a node's output, for when a run fails
func (c *Cluster) Logs(id string) string {
	out, _ := c.run("docker", "logs", "--tail", "40", c.container(id))
	return out
}
