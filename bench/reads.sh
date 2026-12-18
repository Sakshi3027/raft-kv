#!/usr/bin/env bash
# read heavy workload (90% gets) on a 3 node cluster, three ways to do a read:
#   readindex  leader confirms it's still leader with a heartbeat round per read batch
#   lease      leader answers off its lease, no round trip
#   follower   any node answers, after asking the leader for a read index
#   follower-lease  same, but the leader hands out read indexes off its lease
# results go to bench/results/reads/<mode>-<clients>c.json
set -euo pipefail
cd "$(dirname "$0")/.."

DURATION=${DURATION:-15s}
REPEAT=${REPEAT:-3}
CLIENTS=${CLIENTS:-"16 64"}
MODES=${MODES:-"readindex lease follower follower-lease"}

go build -o bin/raft-kv ./cmd/server
go build -o bin/loadgen ./bench/loadgen
mkdir -p bench/results/reads

pids=()
stop() { kill -INT "${pids[@]}" 2>/dev/null || true; wait "${pids[@]}" 2>/dev/null || true; pids=(); }
trap stop EXIT

all="n1=localhost:7101=localhost:8101,n2=localhost:7102=localhost:8102,n3=localhost:7103=localhost:8103"
addrs="localhost:8101,localhost:8102,localhost:8103"

for mode in $MODES; do
  srvflags="" lgflags=""
  case "$mode" in *lease*) srvflags="-lease-reads" ;; esac
  case "$mode" in follower*) lgflags="-follower" ;; esac

  data=$(mktemp -d)
  for i in 1 2 3; do
    peers=$(echo "$all" | tr ',' '\n' | grep -v "^n$i=" | paste -sd, -)
    ./bin/raft-kv -id "n$i" -raft-addr ":$((7100 + i))" -client-addr ":$((8100 + i))" \
      -metrics-addr "" -peers "$peers" -data "$data/n$i" $srvflags 2>/dev/null &
    pids+=($!)
  done
  sleep 2

  for c in $CLIENTS; do
    tries=()
    for r in $(seq 1 "$REPEAT"); do
      out=$(mktemp)
      ./bin/loadgen -addrs "$addrs" -clients "$c" -duration "$DURATION" -ratio 0.9 \
        -label "$mode" -nodes 3 -out "$out" $lgflags > /dev/null
      tries+=("$out")
    done
    python3 - "bench/results/reads/${mode}-${c}c.json" "${tries[@]}" <<'PY'
import json, sys
runs = sorted((json.load(open(f)) for f in sys.argv[2:]), key=lambda r: r["total_ops_per_sec"])
mid = runs[len(runs) // 2]
mid["repeats"] = len(runs)
json.dump(mid, open(sys.argv[1], "w"), indent=2)
print(f"{mid['label']:14} clients={mid['clients']:3}  {mid['total_ops_per_sec']:.0f} ops/s  read p50 {mid['reads']['p50_ms']:.2f}ms p99 {mid['reads']['p99_ms']:.2f}ms")
PY
  done
  stop
done
