#!/usr/bin/env bash
# multi-raft where it's supposed to help: every node is its own small machine.
# each node runs in a container capped at CPUS cores (default 0.25), clients on
# the host. configs are nodes:groups:replicas
#   3:1:0   the plain cluster, every node does every write
#   3:4:0   4 groups but still on every node, leaders spread, work doesn't
#   6:6:3   twice the nodes, each group on 3 of them, each node does half the writes
# results go to bench/results/scaleout/<nodes>n-<groups>g-<replicas>r.json
#   ./bench/scaleout.sh                 (builds raft-kv:dev first)
#   SKIP_BUILD=1 CPUS=0.5 ./bench/scaleout.sh
set -euo pipefail
cd "$(dirname "$0")/.."

DURATION=${DURATION:-15s}
REPEAT=${REPEAT:-3}
CLIENTS=${CLIENTS:-64}
CPUS=${CPUS:-0.25}
CONFIGS=${CONFIGS:-"3:1:0 3:4:0 6:6:3"}
NET=raftbench

[ -z "${SKIP_BUILD:-}" ] && docker build -t raft-kv:dev .
go build -o bin/loadgen ./bench/loadgen
mkdir -p bench/results/scaleout

cleanup() { docker rm -f -v $(docker ps -aq --filter name=rb-n) >/dev/null 2>&1 || true; }
trap 'cleanup; docker network rm $NET >/dev/null 2>&1 || true' EXIT
docker network create $NET >/dev/null 2>&1 || true

for cfg in $CONFIGS; do
  IFS=: read -r n g r <<< "$cfg"
  cleanup
  addrs=""
  for i in $(seq 1 "$n"); do
    peers=""
    for j in $(seq 1 "$n"); do
      [ "$i" = "$j" ] && continue
      peers+="n$j=rb-n$j:7000=localhost:$((8300 + j)),"
    done
    docker run -d --name "rb-n$i" --network $NET --cpus "$CPUS" -p "$((8300 + i)):8000" -p "$((9300 + i)):9000" raft-kv:dev \
      -id "n$i" -advertise-raft "rb-n$i:7000" -advertise-client "localhost:$((8300 + i))" \
      -peers "${peers%,}" -shards "$g" -replicas "$r" >/dev/null
    addrs+="localhost:$((8300 + i)),"
  done
  addrs=${addrs%,}
  sleep 5

  tries=()
  for k in $(seq 1 "$REPEAT"); do
    out=$(mktemp)
    ./bin/loadgen -addrs "$addrs" -clients "$CLIENTS" -duration "$DURATION" \
      -label "$n nodes, $g groups" -nodes "$n" -out "$out" > /dev/null
    tries+=("$out")
  done
  # how many groups each node ended up leading
  led=$(for i in $(seq 1 "$n"); do curl -s "localhost:$((9300 + i))/metrics" | grep -c '^raft_is_leader{.*} 1' || true; done | paste -sd/ -)
  python3 - "bench/results/scaleout/${n}n-${g}g-${r}r.json" "$n" "$g" "$r" "$led" "$CPUS" "${tries[@]}" <<'PY'
import json, sys
a = sys.argv
runs = sorted((json.load(open(f)) for f in a[7:]), key=lambda r: r["total_ops_per_sec"])
mid = runs[len(runs) // 2]
mid.update(repeats=len(runs), nodes=int(a[2]), groups=int(a[3]), replicas=int(a[4]), leaders_per_node=a[5], cpus_per_node=float(a[6]))
json.dump(mid, open(a[1], "w"), indent=2)
print(f"{mid['nodes']} nodes {mid['groups']} groups r={mid['replicas']}  leaders {mid['leaders_per_node']:12}  {mid['total_ops_per_sec']:.0f} ops/s  p50 write {mid['writes']['p50_ms']:.1f}ms  p99 write {mid['writes']['p99_ms']:.1f}ms")
PY
done
