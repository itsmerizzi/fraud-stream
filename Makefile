GO_IMAGE := golang:1.25-alpine
DOCKER_GO := docker run --rm -v $(CURDIR):/app -w /app -v fs-gomod:/go/pkg/mod -v fs-gobuild:/root/.cache/go-build
GO := $(DOCKER_GO) $(GO_IMAGE)
LINT_IMAGE := golangci/golangci-lint:v2.15.0

.PHONY: up down topics generate engine engine-logs engine-stop lag detection test fmt vet lint tidy

up:
	docker compose up -d --wait

down:
	docker compose --profile "*" down

# Lists the topics in the broker.
topics:
	docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --list

# Publishes simulated transactions. Example: make generate RATE=5000 DURATION=30s ARGS="-fraud-ratio=0.05"
RATE ?= 0
DURATION ?= 30s
ARGS ?=
generate:
	docker compose --profile generator run --rm generator -rate=$(RATE) -duration=$(DURATION) $(ARGS)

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

test:
	$(GO) go test ./...

fmt:
	$(GO) gofmt -l -w .

vet:
	$(GO) go vet ./...

lint:
	docker run --rm -v $(CURDIR):/app -w /app -v fs-gomod:/go/pkg/mod -v fs-golangci:/root/.cache $(LINT_IMAGE) golangci-lint run

tidy:
	$(GO) go mod tidy
