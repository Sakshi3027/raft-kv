// Command raftctl is a small cli for raft-kv.
//
//	raftctl put user:1 sakshi
//	raftctl get user:1
//	raftctl delete user:1
//	raftctl members
//	raftctl add-node n4 localhost:7004 localhost:8004
//	raftctl remove-node n4
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/Sakshi3027/raft-kv/client"
	"github.com/Sakshi3027/raft-kv/proto/kvpb"
)

func main() {
	addrs := flag.String("addrs", "localhost:8001,localhost:8002,localhost:8003", "client api addresses")
	timeout := flag.Duration("timeout", 5*time.Second, "give up after this long")
	verbose := flag.Bool("v", false, "print which node answered")
	follower := flag.Bool("follower", false, "let any node answer gets, not just the leader")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: raftctl [flags] put <key> <value> | get <key> | delete <key>")
		fmt.Fprintln(os.Stderr, "       raftctl [flags] members | add-node <id> <raft addr> <client addr> | remove-node <id>")
		flag.PrintDefaults()
	}
	flag.Parse()
	args := flag.Args()
	if len(args) == 1 && args[0] == "members" {
		args = append(args, "")
	}
	if len(args) < 2 {
		flag.Usage()
		os.Exit(2)
	}

	c := client.New(strings.Split(*addrs, ","))
	c.FollowerReads = *follower
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	var err error
	switch cmd, key := args[0], args[1]; cmd {
	case "put":
		if len(args) != 3 {
			flag.Usage()
			os.Exit(2)
		}
		err = c.Put(ctx, key, []byte(args[2]))
		if err == nil {
			fmt.Println("OK")
		}
	case "get":
		var v []byte
		var found bool
		v, found, err = c.Get(ctx, key)
		if err == nil {
			if found {
				fmt.Println(string(v))
			} else {
				fmt.Println("(not found)")
			}
		}
	case "delete", "del":
		err = c.Delete(ctx, key)
		if err == nil {
			fmt.Println("OK")
		}
	case "members":
		var nodes []*kvpb.NodeInfo
		var leader string
		nodes, leader, err = c.Members(ctx)
		if err == nil {
			printNodes(nodes, leader)
		}
		// with several raft groups, show who leads each one
		if n, _ := c.Shards(ctx); err == nil && n > 1 {
			fmt.Printf("\n%d raft groups, leaders:", n)
			for g := 0; g < n; g++ {
				_, l, gerr := c.MembersOf(ctx, g)
				if gerr != nil {
					l = "?"
				}
				fmt.Printf("  %d=%s", g, l)
			}
			fmt.Println()
		}
	case "add-node":
		if len(args) != 4 {
			flag.Usage()
			os.Exit(2)
		}
		var nodes []*kvpb.NodeInfo
		nodes, err = c.AddNode(ctx, &kvpb.NodeInfo{Id: args[1], RaftAddr: args[2], ClientAddr: args[3]})
		if err == nil {
			printNodes(nodes, "")
		}
	case "remove-node":
		var nodes []*kvpb.NodeInfo
		nodes, err = c.RemoveNode(ctx, key)
		if err == nil {
			printNodes(nodes, "")
		}
	default:
		flag.Usage()
		os.Exit(2)
	}

	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
	if *verbose {
		fmt.Fprintln(os.Stderr, "leader:", c.Leader())
	}
}

func printNodes(nodes []*kvpb.NodeInfo, leader string) {
	for _, n := range nodes {
		mark := ""
		if n.Id == leader {
			mark = "  (leader)"
		}
		fmt.Printf("%-4s raft=%-16s client=%s%s\n", n.Id, n.RaftAddr, n.ClientAddr, mark)
	}
}
