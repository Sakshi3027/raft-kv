// Package shard maps keys to raft groups. client and server both use it, so
// they always agree on where a key lives.
package shard

import (
	"hash/fnv"
	"sort"
)

// For returns the group that owns key when the cluster runs n groups
func For(key string, n int) int {
	if n <= 1 {
		return 0
	}
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() % uint32(n))
}

// Place picks which nodes host group g: replicas of them, walking the sorted
// ids round robin so groups spread evenly. replicas <= 0 or >= len(ids)
// means every node hosts every group. every node computes the same answer
// from the same -peers list, so nobody has to agree on it at runtime.
func Place(ids []string, g, replicas int) []string {
	sorted := append([]string(nil), ids...)
	sort.Strings(sorted)
	if replicas <= 0 || replicas >= len(sorted) {
		return sorted
	}
	out := make([]string, 0, replicas)
	for k := 0; k < replicas; k++ {
		out = append(out, sorted[(g+k)%len(sorted)])
	}
	return out
}
