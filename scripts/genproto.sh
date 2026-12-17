#!/usr/bin/env bash
# regenerates go code from proto/*.proto
# needs: protoc (or python grpcio-tools), protoc-gen-go, protoc-gen-go-grpc
set -euo pipefail

cd "$(dirname "$0")/.."
export PATH="$PATH:$(go env GOPATH)/bin"

if command -v protoc >/dev/null 2>&1; then
  PROTOC=(protoc)
else
  PROTOC=(python3 -m grpc_tools.protoc)
fi

"${PROTOC[@]}" -I proto \
  --go_out=. --go_opt=module=github.com/Sakshi3027/raft-kv \
  --go-grpc_out=. --go-grpc_opt=module=github.com/Sakshi3027/raft-kv \
  proto/raft.proto proto/kv.proto
