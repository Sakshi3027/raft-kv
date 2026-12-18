#!/usr/bin/env bash
# benchmarks a local 3 node and 5 node cluster at a few client counts.
# results go to bench/results/<nodes>n-<clients>c.json
#   ./bench/run.sh               (defaults)
#   DURATION=30s CLIENTS="8 32" ./bench/run.sh
set -euo pipefail
cd "$(dirname "$0")/.."

DURATION=${DURATION:-15s}
REPEAT=${REPEAT:-3}   # runs per config, the median (by total ops/sec) is kept
CLIENTS=${CLIENTS:-"4 16 64"}
SIZES=${SIZES:-"3 5"}

go build -o bin/raft-kv ./cmd/server
go build -o bin/loadgen ./bench/loadgen
mkdir -p bench/results

pids=()
stop() { kill -INT "${pids[@]}" 2>/dev/null || true; wait "${pids[@]}" 2>/dev/null || true; pids=(); }
trap stop EXIT

for n in $SIZES; do
  data=$(mktemp -d)
  all="" addrs=""
  for i in $(seq 1 "$n"); do
    all+="n$i=localhost:$((7100 + i))=localhost:$((8100 + i)),"
    addrs+="localhost:$((8100 + i)),"
  done
  all=${all%,} addrs=${addrs%,}

  for i in $(seq 1 "$n"); do
    peers=$(echo "$all" | tr ',' '\n' | grep -v "^n$i=" | paste -sd, -)
    ./bin/raft-kv -id "n$i" -raft-addr ":$((7100 + i))" -client-addr ":$((8100 + i))" \
      -metrics-addr "" -peers "$peers" -data "$data/n$i" 2>/dev/null &
    pids+=($!)
  done
  sleep 2

  for c in $CLIENTS; do
    tries=()
    for r in $(seq 1 "$REPEAT"); do
      out=$(mktemp)
      ./bin/loadgen -addrs "$addrs" -clients "$c" -duration "$DURATION" \
        -label "${n} nodes" -nodes "$n" -out "$out" > /dev/null
      tries+=("$out")
    done
    # keep the median run, this box is noisy
    python3 - "bench/results/${n}n-${c}c.json" "${tries[@]}" <<'PY'
import json, sys
runs = sorted((json.load(open(f)) for f in sys.argv[2:]), key=lambda r: r["total_ops_per_sec"])
mid = runs[len(runs) // 2]
mid["repeats"] = len(runs)
json.dump(mid, open(sys.argv[1], "w"), indent=2)
print(f"{mid['label']} clients={mid['clients']}  median of {len(runs)}: {mid['total_ops_per_sec']:.0f} ops/s  p99 write {mid['writes']['p99_ms']:.1f}ms")
PY
  done
  stop
done
