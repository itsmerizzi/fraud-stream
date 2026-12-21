GO_IMAGE := golang:1.25-alpine
DOCKER_GO := docker run --rm -v $(CURDIR):/app -w /app -v fs-gomod:/go/pkg/mod -v fs-gobuild:/root/.cache/go-build
GO := $(DOCKER_GO) $(GO_IMAGE)
LINT_IMAGE := golangci/golangci-lint:v2.15.0

# CLUSTER=1 runs every compose command against the 3-broker override (docker-compose.cluster.yml).
# Default: on when the cluster containers exist (so `make engine` after `make cluster` needs nothing
# extra), off otherwise. Force it with `make up CLUSTER=0|1`.
CLUSTER ?= $(if $(shell docker ps -aq --filter name=fraud-stream-kafka-2),1,0)
export CLUSTER
ifeq ($(CLUSTER),1)
export COMPOSE_FILE := docker-compose.yml:docker-compose.cluster.yml
endif

.PHONY: cluster clusterrun topics-describe sink sink-logs sink-stop psql sinkcheck sinkbench sinkrun test-db investigator investigator-logs investigator-stop risk-set investcheck investigate statecheck killtest verify stress profile up down topics generate engine engine-logs engine-stop lag detection test fmt vet lint tidy

# Single broker (development). `make cluster` starts 3 brokers instead (replication 3, min ISR 2).
up:
	docker compose up -d --wait

cluster:
	$(MAKE) up CLUSTER=1

down:
	docker compose --profile "*" down

# Lists the topics in the broker.
topics:
	docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --list

# Partitions, leaders, replicas and ISR of every topic.
topics-describe:
	docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --describe

# Phase 8 runs (wipe the stack): SCENARIO throughput (CLUSTER=0 or 1), kill1 or kill2 (need CLUSTER=1).
# Example: make clusterrun SCENARIO=kill1 CLUSTER=1
clusterrun:
	scripts/cluster.sh $(SCENARIO)

# Publishes simulated transactions. Example: make generate RATE=5000 DURATION=30s ARGS="-fraud-ratio=0.05"
RATE ?= 0
DURATION ?= 30s
ARGS ?=
generate:
	docker compose --profile generator run --rm --name generator-1 generator -rate=$(RATE) -duration=$(DURATION) $(ARGS)

# Starts the rules engine replicas in the background. Example: make engine REPLICAS=3
REPLICAS ?= 1
engine:
	docker compose --profile engine up -d --scale engine=$(REPLICAS) engine

engine-logs:
	docker compose --profile engine logs -f engine

engine-stop:
	docker compose --profile engine stop engine

# Consumer group lag per partition.
lag:
	docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:19092 --describe --group fraud-engine

# Compares the decisions topic with the generator labels (needs a fresh topic).
detection:
	docker run --rm --network host -v $(CURDIR):/app -w /app -v fs-gomod:/go/pkg/mod -v fs-gobuild:/root/.cache/go-build $(GO_IMAGE) go run ./cmd/detection

# Replays the transactions topic through the rules and compares with the published decisions (false alarms and missed flags).
statecheck:
	docker run --rm --network host -v $(CURDIR):/app -w /app -v fs-gomod:/go/pkg/mod -v fs-gobuild:/root/.cache/go-build $(GO_IMAGE) go run ./cmd/statecheck $(ARGS)

# Counts decisions (read_committed): total, distinct, duplicates and, with ARGS="-sent=N", missing.
verify:
	docker run --rm --network host -v $(CURDIR):/app -w /app -v fs-gomod:/go/pkg/mod -v fs-gobuild:/root/.cache/go-build $(GO_IMAGE) go run ./cmd/verify $(ARGS)

# Resets the stack, SIGKILLs engine replicas during a load and verifies the decisions. It wipes the broker.
# Example: make killtest MODE=at-least-once COUNT=5000000 RATE=50000
MODE ?= exactly-once
COUNT ?= 5000000
KILL_RATE ?= 50000
killtest:
	scripts/killtest.sh $(MODE) $(COUNT) $(KILL_RATE)

# Steps the generator rate against REPLICAS engine replicas and prints where lag stops being flat.
# Example: make stress REPLICAS=3 RATES="100000 200000 300000" STEP=90 GENERATORS=6
RATES ?= 50000 100000 200000 300000 400000
STEP ?= 90
GENERATORS ?= 6
stress:
	scripts/stress.sh $(REPLICAS) "$(RATES)" $(STEP) $(GENERATORS)

# 30 s CPU profile of one engine replica (run it while a load is on). Example: make profile > profile.txt
profile:
	docker compose --profile engine run --rm --no-deps --entrypoint sh engine -c 'wget -qO /tmp/p.gz "http://engine:2112/debug/pprof/profile?seconds=30" && go tool pprof -top -nodecount=25 /tmp/p.gz && go tool pprof -top -cum -nodecount=25 /tmp/p.gz'

# Starts the risk service and INVESTIGATORS investigator replicas. Example: make investigator INVESTIGATORS=2
INVESTIGATORS ?= 1
investigator:
	docker compose --profile investigator up -d --scale investigator=$(INVESTIGATORS) riskapi investigator

investigator-logs:
	docker compose --profile investigator logs -f investigator riskapi

investigator-stop:
	docker compose --profile investigator stop investigator riskapi

# Changes the risk service at runtime. Example: make risk-set SET="latency=500ms&jitter=2s&error-rate=0.2"
SET ?=
risk-set:
	curl -s -X POST "localhost:8081/admin?$(SET)"

# Every suspicious decision must have exactly one result or one DLQ entry (needs a fresh stack).
investcheck:
	docker run --rm --network host -v $(CURDIR):/app -w /app -v fs-gomod:/go/pkg/mod -v fs-gobuild:/root/.cache/go-build $(GO_IMAGE) go run ./cmd/investcheck $(ARGS)

# Phase 6 runs. Each resets the stack and writes docs/results/phase-6-<name>.tsv; see the README.
# Example: make investigate SCENARIO=degrade
SCENARIO ?= steady
investigate:
	scripts/investigate.sh $(SCENARIO)

# Starts the Postgres sink replicas. Example: make sink SINKS=2 STRATEGY=multi (strategy: row, multi, copy)
SINKS ?= 1
STRATEGY ?= copy
sink:
	SINK_STRATEGY=$(STRATEGY) docker compose --profile sink up -d --scale sink=$(SINKS) sink

sink-logs:
	docker compose --profile sink logs -f sink

sink-stop:
	docker compose --profile sink stop sink

# Opens psql in the database. Example: make psql ARGS='-c "SELECT count(*) FROM decisions"'
psql:
	docker compose exec postgres psql -U fraud -d fraud $(ARGS)

# After a run with sink lag 0: rows in Postgres == distinct decisions in Kafka, no transaction ID twice (scripts/sinkcheck.sql).
sinkcheck:
	scripts/sinkcheck.sh

# Phase 7 (a): strategies x batch sizes against a backlog. Wipes the stack. Example: make sinkbench BENCH_COUNT=1000000
BENCH_COUNT ?= 1000000
sinkbench:
	scripts/sinkbench.sh $(BENCH_COUNT)

# Phase 7 (b) to (d): scenario steady, slowdb or kill. Wipes the stack. Example: make sinkrun SINK_SCENARIO=slowdb
SINK_SCENARIO ?= steady
sinkrun:
	scripts/sinkrun.sh $(SINK_SCENARIO)

test:
	$(GO) go test ./...

# Also runs the tests that need Postgres (idempotent write, every strategy); needs `make up`.
test-db:
	docker run --rm --network host -e SINK_TEST_DSN=postgres://fraud:fraud@localhost:5433/fraud -v $(CURDIR):/app -w /app -v fs-gomod:/go/pkg/mod -v fs-gobuild:/root/.cache/go-build $(GO_IMAGE) go test -count=1 ./internal/sink/

fmt:
	$(GO) gofmt -l -w .

vet:
	$(GO) go vet ./...

lint:
	docker run --rm -v $(CURDIR):/app -w /app -v fs-gomod:/go/pkg/mod -v fs-golangci:/root/.cache $(LINT_IMAGE) golangci-lint run

tidy:
	$(GO) go mod tidy
