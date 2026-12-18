.PHONY: build test race vet fmt clean proto cluster chaos

build:
	go build -o bin/raft-kv ./cmd/server
	go build -o bin/raftctl ./cmd/client

test:
	go test ./...

race:
	go test -race -count=1 -short ./...

# full length chaos run, ~15s
chaos:
	go test -race -count=1 -v -run 'Chaos|Crash|Partition|Isolated|Flaky' ./test/fault/

vet:
	go vet ./...

fmt:
	gofmt -s -w .

clean:
	rm -rf bin data

proto:
	./scripts/genproto.sh

cluster:
	./scripts/cluster.sh
