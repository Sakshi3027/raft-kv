#!/usr/bin/env bash
# runs a 3 node cluster on localhost, ctrl-c stops all of them
# raft on 7001-7003, client api on 8001-8003, metrics on 9101-9103, data in ./data/n1..n3
set -euo pipefail
cd "$(dirname "$0")/.."

go build -o bin/raft-kv ./cmd/server
go build -o bin/raftctl ./cmd/client
mkdir -p data

all="n1=localhost:7001=localhost:8001,n2=localhost:7002=localhost:8002,n3=localhost:7003=localhost:8003"
pids=()
trap 'kill -INT "${pids[@]}" 2>/dev/null; wait' EXIT INT TERM

for i in 1 2 3; do
  peers=$(echo "$all" | tr ',' '\n' | grep -v "^n$i=" | paste -sd, -)
  ./bin/raft-kv -id "n$i" -raft-addr ":700$i" -client-addr ":800$i" -metrics-addr ":910$i" \
    -peers "$peers" -data "data/n$i" &
  pids+=($!)
done

wait
