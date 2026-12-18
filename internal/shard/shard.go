// Package shard maps keys to raft groups. client and server both use it, so
// they always agree on where a key lives.
package shard

import "hash/fnv"

// For returns the group that owns key when the cluster runs n groups
func For(key string, n int) int {
	if n <= 1 {
		return 0
	}
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() % uint32(n))
}
