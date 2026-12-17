GO_IMAGE := golang:1.25-alpine
DOCKER_GO := docker run --rm -v $(CURDIR):/app -w /app -v fs-gomod:/go/pkg/mod -v fs-gobuild:/root/.cache/go-build
GO := $(DOCKER_GO) $(GO_IMAGE)
LINT_IMAGE := golangci/golangci-lint:v2.15.0

.PHONY: up down topics test fmt vet lint tidy

up:
	docker compose up -d --wait

down:
	docker compose down

# Lists the topics in the broker.
topics:
	docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --list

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
