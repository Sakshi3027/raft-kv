#!/usr/bin/env bash
# same 3 node cluster with 1, 2, 4 and 8 raft groups, 64 clients, 50% reads.
# results go to bench/results/shards/<groups>g.json
set -euo pipefail
cd "$(dirname "$0")/.."

DURATION=${DURATION:-15s}
REPEAT=${REPEAT:-3}
CLIENTS=${CLIENTS:-64}
GROUPS_LIST=${GROUPS_LIST:-"1 2 4 8"}

go build -o bin/raft-kv ./cmd/server
go build -o bin/loadgen ./bench/loadgen
mkdir -p bench/results/shards

pids=()
stop() { kill -INT "${pids[@]}" 2>/dev/null || true; wait "${pids[@]}" 2>/dev/null || true; pids=(); }
trap stop EXIT

all="n1=localhost:7101=localhost:8101,n2=localhost:7102=localhost:8102,n3=localhost:7103=localhost:8103"
addrs="localhost:8101,localhost:8102,localhost:8103"

for g in $GROUPS_LIST; do
  data=$(mktemp -d)
  for i in 1 2 3; do
    peers=$(echo "$all" | tr ',' '\n' | grep -v "^n$i=" | paste -sd, -)
    ./bin/raft-kv -id "n$i" -raft-addr ":$((7100 + i))" -client-addr ":$((8100 + i))" \
      -metrics-addr "" -peers "$peers" -data "$data/n$i" -shards "$g" 2>/dev/null &
    pids+=($!)
  done
  sleep 3

  tries=()
  for r in $(seq 1 "$REPEAT"); do
    out=$(mktemp)
    ./bin/loadgen -addrs "$addrs" -clients "$CLIENTS" -duration "$DURATION" \
      -label "$g groups" -nodes 3 -out "$out" > /dev/null
    tries+=("$out")
  done
  python3 - "bench/results/shards/${g}g.json" "$g" "${tries[@]}" <<'PY'
import json, sys
runs = sorted((json.load(open(f)) for f in sys.argv[3:]), key=lambda r: r["total_ops_per_sec"])
mid = runs[len(runs) // 2]
mid["repeats"], mid["groups"] = len(runs), int(sys.argv[2])
json.dump(mid, open(sys.argv[1], "w"), indent=2)
print(f"{mid['groups']} groups  {mid['total_ops_per_sec']:.0f} ops/s  p50 write {mid['writes']['p50_ms']:.1f}ms  p99 write {mid['writes']['p99_ms']:.1f}ms")
PY
  stop
done
