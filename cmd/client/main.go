// Command raftctl is a small cli for raft-kv.
//
//	raftctl put user:1 sakshi
//	raftctl get user:1
//	raftctl delete user:1
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/Sakshi3027/raft-kv/client"
)

func main() {
	addrs := flag.String("addrs", "localhost:8001,localhost:8002,localhost:8003", "client api addresses")
	timeout := flag.Duration("timeout", 5*time.Second, "give up after this long")
	verbose := flag.Bool("v", false, "print which node answered")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: raftctl [flags] put <key> <value> | get <key> | delete <key>")
		flag.PrintDefaults()
	}
	flag.Parse()
	args := flag.Args()
	if len(args) < 2 {
		flag.Usage()
		os.Exit(2)
	}

	c := client.New(strings.Split(*addrs, ","))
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
