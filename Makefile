.PHONY: all build build-all run test bench web-install web-dev web-build docker-build docker-up docker-down docker-smoke clean help

BINARY=bin/omniserve
MEMBERSHIP_BINARY=bin/membership
MOCKWORKER_BINARY=bin/mockworker
PORT=8081

all: build-all

help:
	@echo "OmniServe-Go Build and Execution Commands:"
	@echo "  make build        - Compile the OmniServe-Go gateway binary"
	@echo "  make build-all    - Compile gateway, membership, and synthetic worker binaries"
	@echo "  make run          - Start the gateway daemon on port $(PORT) (internal mock workers)"
	@echo "  make test         - Run full Go test suite with race detector"
	@echo "  make bench        - Run dynamic batching & sync.Pool allocation benchmarks"
	@echo "  make web-install  - Install React dashboard npm dependencies"
	@echo "  make web-dev      - Run Vite observability dashboard on http://localhost:5175"
	@echo "  make web-build    - Build production assets for the frontend"
	@echo "  make docker-build - Build all Docker Compose images"
	@echo "  make docker-up    - Start local multi-gateway demo stack via Docker Compose"
	@echo "  make docker-down  - Stop and remove local Docker Compose stack"
	@echo "  make docker-smoke - Run end-to-end smoke checks against the Compose stack"
	@echo "  make clean        - Remove compiled binaries and temporary artifacts"

build:
	@mkdir -p bin
	go build -o $(BINARY) ./cmd/omniserve
	@echo "Built $(BINARY) successfully."

build-all:
	@mkdir -p bin
	go build -o $(BINARY) ./cmd/omniserve
	go build -o $(MEMBERSHIP_BINARY) ./cmd/membership
	go build -o $(MOCKWORKER_BINARY) ./cmd/mockworker
	@echo "Built $(BINARY), $(MEMBERSHIP_BINARY), and $(MOCKWORKER_BINARY) successfully."

run: build
	./$(BINARY) -port=$(PORT) -batch-size=16 -batch-timeout-ms=10 -queue-capacity=2048 -workers=3

test:
	go test -race -count=1 ./...

bench:
	go test -v -bench=. -benchmem ./test/...

web-install:
	cd web && npm install

web-dev:
	cd web && npm run dev -- --port 5175

web-build:
	cd web && npm run build

docker-build:
	docker compose build

docker-up:
	docker compose up --build -d --wait

docker-down:
	docker compose down

docker-smoke:
	./scripts/smoke.sh

clean:
	rm -rf bin/
