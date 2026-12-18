.PHONY: build test race vet fmt clean proto cluster chaos sim jepsen alerts-test fuzz cluster-up cluster-down cluster-logs

build:
	go build -o bin/raft-kv ./cmd/server
	go build -o bin/raftctl ./cmd/client

test:
	go test ./...

race:
	go test -race -count=1 -short ./...

# seeded simulation, SIM_SEEDS=200 make sim for a long run, replay one with
# go test ./test/sim -run TestSimulation -seed=<n> -v
sim:
	SIM_SEEDS=$${SIM_SEEDS:-50} go test -race -count=1 -run TestSimulation ./test/sim/

# real containers, real network cuts. needs docker. JEPSEN_TIME=2m for longer
jepsen:
	docker build --target jepsen -t raft-kv:jepsen .
	cd test/jepsen && go test -tags jepsen -count=1 -v -timeout 30m .

# every fuzz target for FUZZTIME each (default 30s)
FUZZTIME ?= 30s
fuzz:
	go test -run=^$$ -fuzz=FuzzAppendEntries -fuzztime=$(FUZZTIME) ./internal/raft
	go test -run=^$$ -fuzz=FuzzUnwrapSnapshot -fuzztime=$(FUZZTIME) ./internal/raft
	go test -run=^$$ -fuzz=FuzzApply -fuzztime=$(FUZZTIME) ./internal/kv
	go test -run=^$$ -fuzz=FuzzRestore -fuzztime=$(FUZZTIME) ./internal/kv

# promtool checks the alert rules and runs their unit tests
alerts-test:
	docker run --rm --entrypoint promtool -v $(CURDIR)/deploy:/d -w /d prom/prometheus:v3.1.0 check rules alerts.yml
	docker run --rm --entrypoint promtool -v $(CURDIR)/deploy:/d -w /d prom/prometheus:v3.1.0 test rules alerts_test.yml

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

COMPOSE = docker compose -f deploy/docker-compose.yml

# 3 nodes + prometheus in docker, prometheus on http://localhost:9090
cluster-up:
	$(COMPOSE) up -d --build

cluster-down:
	$(COMPOSE) down -v

cluster-logs:
	$(COMPOSE) logs -f n1 n2 n3
