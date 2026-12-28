# OmniServe-Go

[![CI](https://github.com/Mallikarjun-Karalatti/OmniServe-Go/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Mallikarjun-Karalatti/OmniServe-Go/actions/workflows/ci.yml)

> **Pure-stdlib Go inference gateway with continuous dynamic batching, prefix-aware consistent-hash routing, circuit breaking, backpressure, SSE streaming, and cross-process HTTP membership synchronization.**

OmniServe-Go exposes an OpenAI-compatible `/v1/chat/completions` API in front of HTTP/SSE inference workers. It implements bounded priority queuing, time/size-bounded dynamic batching, per-worker concurrency limits, deadline propagation, bounded upstream retries with retry budgets, worker draining, single-probe half-open recovery, and an optional single-node HTTP membership control plane for synchronizing multiple gateway instances.

> **Important Scope Disclaimers**
> - **`cmd/mockworker` is synthetic**: it speaks the OpenAI-compatible HTTP/SSE protocol with configurable delays so you can exercise forwarding, streaming, retries, and failover locally. It does **not** run a real LLM or GPU backend.
> - **`cmd/membership` is a single-node HTTP control plane**: it demonstrates cross-process membership synchronization, monotonic revisions, epoch detection, and compaction recovery between independent gateways. It is **not** a replicated HA consensus system (no Raft/etcd).
> - **No fabricated GPU benchmarks**: measure local Go performance directly on your machine using `make bench`.

---

## Quickstart: Local Multi-Gateway Stack (Docker Compose)

The Compose topology starts six containers bound to `127.0.0.1`:

| Service | Host Port | Binary / Image | Role |
| :--- | :--- | :--- | :--- |
| `membership` | `:8090` | `cmd/membership` | Single-node HTTP/SSE membership control plane seeded with `Worker-1` and `Worker-2` |
| `worker-1` | `:9001` | `cmd/mockworker` | Synthetic OpenAI-compatible HTTP/SSE worker (`Worker-1`) |
| `worker-2` | `:9002` | `cmd/mockworker` | Synthetic OpenAI-compatible HTTP/SSE worker (`Worker-2`) |
| `gateway-1` | `:8081` | `cmd/omniserve` | Gateway instance #1 synced from `membership` (`-max-attempts=2`, `-inference-timeout=15s`) |
| `gateway-2` | `:8082` | `cmd/omniserve` | Gateway instance #2 synced from `membership` |
| `web` | `:5175` | `web/` (`nginx`) | React/Vite observability dashboard proxying `/v1`, `/api`, `/health` to `gateway-1` |

```bash
# Build and start all services, waiting for healthchecks
make docker-up

# Verify health, membership sync across both gateways, JSON + SSE streaming,
# simulated worker failure/failover, and dynamic member add/remove
make docker-smoke

# Open the dashboard at http://localhost:5175

# Stop and clean up containers
make docker-down
```

To enable optional bearer authentication between the gateways and `membership`, export `OMNISERVE_MEMBERSHIP_TOKEN` before running `make docker-up` and `make docker-smoke`.

### Observability (Prometheus & Grafana)

Both gateways expose dependency-free Prometheus text exposition metrics at `GET /metrics` (`:8081/metrics`, `:8082/metrics`) covering request throughput/outcomes, latency/TTFT/queue-wait histograms, queue depth/capacity, batch sizes, active SSE streams/errors, upstream attempts/retries/budget denials, worker health/saturation/draining, KV-cache hits/misses, and membership revision/sync health.

To launch Prometheus (`:9090`) and Grafana (`:3000`, pre-provisioned with the **OmniServe-Go Gateway Overview** dashboard and anonymous read-only viewer access for localhost demos) alongside the stack:

```bash
docker compose --profile observability up --build -d
```

Example PromQL queries:

```promql
# Cluster p99 request latency
histogram_quantile(0.99, sum by (le) (rate(omniserve_request_duration_seconds_bucket[1m])))

# Error rate by terminal outcome
sum by (outcome) (rate(omniserve_request_outcomes_total{outcome!="success"}[1m]))

# Worker concurrency saturation (0..1)
omniserve_worker_active_requests / clamp_min(omniserve_worker_max_concurrent, 1)

# KV-cache hit ratio
sum(rate(omniserve_kv_cache_hits_total[1m]))
  / clamp_min(sum(rate(omniserve_kv_cache_hits_total[1m])) + sum(rate(omniserve_kv_cache_misses_total[1m])), 0.0001)
```

---

## Architecture Overview

```mermaid
flowchart TB
    Client["Client / curl"] --> GW1["gateway-1 :8081"]
    Client --> GW2["gateway-2 :8082"]
    Web["web dashboard :5175 (nginx)"] -->|"/v1, /api, /health"| GW1

    subgraph GW1Core["Gateway Pipeline (identical in gateway-2)"]
        direction LR
        Val["Validation & Limits"] --> Adm["Admission (429)"]
        Adm --> Q["Bounded Priority Queue"]
        Q --> B["Dynamic Batcher (sync.Pool)"]
        B --> R["FNV-1a Hash Ring + Breaker"]
    end

    GW1 -.-> GW1Core
    GW1 <-->|"SSE watch + snapshot sync"| Mem["membership :8090 (single-node HTTP)"]
    GW2 <-->|"SSE watch + snapshot sync"| Mem

    GW1 --> W1["worker-1 :9001 (synthetic HTTP/SSE)"]
    GW1 --> W2["worker-2 :9002 (synthetic HTTP/SSE)"]
    GW2 --> W1
    GW2 --> W2

    Prom["Prometheus :9090 (optional profile)"] -->|"/metrics scrape (5s)"| GW1
    Prom -->|"/metrics scrape (5s)"| GW2
    Graf["Grafana :3000 (optional profile)"] --> Prom
```

### Live Demo Walkthrough (4 Stages)

```bash
# 1. Start the multi-gateway stack + Prometheus/Grafana
docker compose --profile observability up --build -d --wait

# 2. Verify health, membership sync, JSON, SSE [DONE], failover, and dynamic add/remove
make docker-smoke

# 3. Inspect live Prometheus metrics on gateway-1
curl -s http://127.0.0.1:8081/metrics | grep -E '^omniserve_(request_outcomes|worker_state|membership_last_revision)'

# 4. Trigger a simulated worker failure and verify failover + recovery
curl -s -X POST http://127.0.0.1:9001/admin/fail -H "Content-Type: application/json" -d '{"fail":true}'
curl -s -X POST http://127.0.0.1:8081/v1/chat/completions -H "Content-Type: application/json" \
  -d '{"model":"synthetic-demo-model","messages":[{"role":"user","content":"failover"}],"stream":false,"max_tokens":4}'
curl -s -X POST http://127.0.0.1:9001/admin/fail -H "Content-Type: application/json" -d '{"fail":false}'

# Open Dashboard: http://localhost:5175 | Grafana: http://localhost:3000 | Prometheus: http://localhost:9090
```

### Key Implemented Capabilities
- **Request Validation & Body Limits** (`internal/proxy/handler.go`): bounded body decoding (1 MiB chat default, 64 KiB admin), strict JSON handling, structured 400/413 errors before admission or queuing.
- **Backpressure & Admission Control** (`internal/proxy`, `internal/scheduler`, `internal/cluster`): optional gateway-wide in-flight admission cap (`429`), bounded priority queue (`429` full, `503` closed), bounded in-flight batch dispatches, atomic per-worker concurrency limits (`503` + `Retry-After: 1` for non-streaming saturation; SSE error event without `[DONE]` for post-enqueue streaming overload).
- **Real Upstream HTTP & SSE Forwarding** (`internal/cluster/registry.go`): OpenAI-compatible JSON and bounded incremental SSE parsing requiring a blank-line-terminated `data: [DONE]` for success; caller cancellation and gateway timeouts are classified separately from worker breaker failures.
- **Deadline Propagation & Graceful Shutdown** (`internal/scheduler/batcher.go`, `cmd/omniserve/main.go`): request deadlines tighten batch collection timers; shutdown shares a single deadline across HTTP draining, queue closure, batcher draining, and health-check termination.
- **Bounded Retries & Retry Budgets** (`internal/cluster/registry.go`): opt-in retries for eligible upstream failures (`408`, `429`, `502`, `503`, `504`, retryable transport errors) with worker exclusion, exponential backoff with jitter, and token-bucket retry budgets.
- **Worker Lifecycle & Recovery** (`internal/cluster/worker.go`, `internal/cluster/registry.go`): atomic draining state independent of breaker health, bounded parallel `/health` checks, single-probe `Dead -> HalfOpen -> Healthy` recovery, and optional worker TTL expiration.
- **Cross-Process Membership Control Plane** (`internal/cluster/membership.go`, `internal/cluster/http_store.go`, `cmd/membership`): backend-agnostic `MembershipStore` interface, deterministic `MemoryMembershipStore`, and single-node HTTP/SSE `HTTPMembershipServer` / `HTTPMembershipStore` with monotonic revisions, random server epoch detection, and HTTP 410 compaction recovery.

---

## Project Structure

```
.
├── .github/
│   ├── workflows/
│   │   └── ci.yml        # Go, web, and Docker Compose + observability smoke CI
│   └── dependabot.yml    # Monthly minor/patch updates (semver-major ignored)
├── cmd/
│   ├── omniserve/        # Gateway daemon & graceful shutdown
│   ├── membership/       # Single-node HTTP/SSE membership control plane
│   └── mockworker/       # Synthetic OpenAI-compatible HTTP/SSE worker
├── deploy/
│   ├── prometheus/       # Scrape config for gateway-1 and gateway-2
│   └── grafana/          # Provisioned datasource + overview dashboard JSON
├── internal/
│   ├── cluster/          # WorkerNode, ClusterRegistry, retries, SSE client, membership store
│   ├── proxy/            # HTTP validation, admission control, SSE streamer, CORS
│   ├── router/           # FNV-1a prefix hashing & consistent hash ring
│   ├── scheduler/        # Bounded priority queue & continuous dynamic batcher
│   └── telemetry/        # MetricsCollector, snapshots, SSE stream & Prometheus exporter (prometheus.go)
├── web/                  # Vite + React + TypeScript observability console (+ Dockerfile, nginx.conf)
├── scripts/
│   └── smoke.sh          # End-to-end smoke check against the Docker Compose stack
├── test/
│   ├── integration_test.go       # End-to-end loopback HTTP gateway tests
│   ├── cluster_process_test.go   # Cross-process membership sync & compaction tests
│   ├── batcher_benchmark_test.go # Direct forwarding, dynamic batching, routing & pool benchmarks
│   ├── perf_benchmark_test.go    # Filtered ring, TTFT, KV cache, buffer cap & proxy benchmarks
│   └── load_test.go              # Concurrent burst, backpressure & failover tests
├── Dockerfile            # Multi-stage static Go build (omniserve, membership, mockworker targets)
├── compose.yml           # Local multi-gateway demo stack (+ optional observability profile)
└── Makefile
```

---

## Running Without Docker

### Build All Binaries

```bash
make build-all
```

### Option A: Single-Process Mock Fallback

```bash
./bin/omniserve -port=8081 -workers=3
```

### Option B: Explicit Static HTTP Workers

```bash
./bin/mockworker -id=Worker-1 -addr=:9001 &
./bin/mockworker -id=Worker-2 -addr=:9002 &
./bin/omniserve -port=8081 \
  -worker-urls=http://127.0.0.1:9001,http://127.0.0.1:9002 \
  -max-attempts=2 \
  -inference-timeout=15s
```

### Key Gateway Flags (`./bin/omniserve -h`)

| Flag | Default | Description |
| :--- | :--- | :--- |
| `-port` | `8081` | HTTP listen port |
| `-batch-size` | `16` | Maximum dynamic batch size |
| `-batch-timeout-ms` | `10` | Dynamic batch collection window (ms) |
| `-queue-capacity` | `2048` | Bounded queue capacity (`429` when full) |
| `-workers` | `3` | Internal mock workers when neither `-worker-urls` nor `-membership-url` is set |
| `-worker-urls` | `""` | Comma-separated static HTTP/SSE worker URLs |
| `-worker-max-concurrent` | `64` | Per-worker concurrency cap in `-worker-urls` mode |
| `-membership-url` | `""` | Single-node HTTP membership control-plane URL |
| `-membership-token` | `""` | Optional bearer token (falls back to `OMNISERVE_MEMBERSHIP_TOKEN`) |
| `-request-timeout` | `0` | Optional per-request gateway timeout (`0` disables) |
| `-inference-timeout` | `30s` | Per-attempt upstream inference timeout |
| `-max-inflight` | `0` | Optional gateway-wide admission limit (`0` disables) |
| `-max-attempts` | `1` | Maximum upstream attempts including initial attempt (`1` disables retries) |
| `-shutdown-timeout` | `10s` | Shared graceful shutdown deadline |
| `-pprof-addr` | `""` | Optional localhost-only `pprof` listener (e.g. `127.0.0.1:6060`; non-loopback rejected, disabled by default) |

### Verification & Benchmarks

```bash
go vet ./...
make test      # go test -race -count=1 ./...
make bench     # go test -v -bench=. -benchmem ./test/...
```

### Continuous Integration

GitHub Actions (`.github/workflows/ci.yml`, using `actions/*@v7`) runs on pull requests and pushes to `main` (and manual `workflow_dispatch`) with `permissions: contents: read` and no repository secrets:

- **`go`**: checks `gofmt`, runs `go vet ./...`, `go test -race -count=1 ./...`, `make build-all`, and a `-benchtime=1x` benchmark smoke check (Go version read from `go.mod`, `cache: false` because `go.mod` is pure stdlib).
- **`web`**: builds the React/Vite dashboard with **Node 22** (`npm ci && npm run build`). Note: `web/Dockerfile` builds the container image with **`node:26-alpine`** and serves static assets via **`nginx:1.31-alpine`** (Go binaries run on **`alpine:3.25`**).
- **`docker-smoke`**: validates default and `observability` Compose configs plus the Grafana dashboard JSON, boots the Compose stack with healthchecks, runs `./scripts/smoke.sh`, starts Prometheus/Grafana and checks `/-/ready` and `/api/health`, dumps logs on failure, and always tears down with `docker compose --profile observability down -v --remove-orphans`.

Dependabot (`.github/dependabot.yml`) checks `github-actions`, `npm` (`/web`), and `docker` (`/` and `/web`) monthly, ignoring `version-update:semver-major` so breaking major upgrades are performed deliberately.

#### Local Gateway Microbenchmarks (Synthetic / Mock Workers)

Measured on **Apple M3 (8 cores, 16 GiB RAM), `darwin/arm64`, Go `1.26.4`** using `-count=5 -benchmem -benchtime=250ms` (medians of 5 runs):

```bash
go test -run=^$ -bench='Benchmark(DirectForwarding|DynamicBatching|PrefixConsistentHashRouting|HeapChurnSyncPoolBuffer|HashRingGetWorkerWithFilter|TTFTCollector|WorkerKVCache|PutBufferOversized|ProxyChatCompletionJSON|ProxyChatCompletionSSE)$' -benchmem -count=5 -benchtime=250ms ./test/...
```

| Benchmark | Before (median) | After (median) | Delta | Alloc / Memory | Notes |
| :--- | ---: | ---: | ---: | :--- | :--- |
| `HashRingGetWorkerWithFilter/HealthyPrimary-8` | `25.72 ns/op` | `12.07 ns/op` | **-53.1%** | `0 B/op` | Healthy-primary path avoids constructing and initializing the visited map (baseline already reported `0 B/op`) |
| `HashRingGetWorkerWithFilter/Failover-8` | `230.80 ns/op` | `196.90 ns/op` | **-14.7%** | `0 B/op` | Visited map pre-sized to worker count |
| `TTFTCollector-8` | `14.95 ns/op` | `13.18 ns/op` | **-11.8%** | `22 → 0 B/op` | Fixed-size ring buffer replaces slice shift |
| `DynamicBatching-8` (`31.97 req/batch`) | `1,180 ns/op` | `1,016 ns/op` | -13.9% | `587 B/op`, `3 allocs` | Fixed benchmark saturates `MaxBatchSize=32` (run-to-run variance ~878–1,221 ns) |
| `DirectForwarding-8` | `714.00 ns/op` | `725.00 ns/op` | +1.5% | `656 B/op`, `5 allocs` | Unchanged (within noise) |
| `WorkerKVCache-8` (25k-key churn) | `10.76 ns/op` | `106.90 ns/op` | +893.5% | `0 B/op` (capped) | **Intentional memory bound**: 10,000-entry FIFO cap evicts/re-inserts past cap; note `heap_delta_KiB` reported `0` in both runs so this benchmark does not measure a heap reduction (the cap itself is verified by unit test) |
| `PutBufferOversized-8` (1/16 128 KiB outlier) | `98.23 ns/op` | `500.90 ns/op` | +409.9% | `0 → 8,262 B/op` | **Intentional memory bound**: discards buffers `> 64 KiB` so outliers aren't pinned in `sync.Pool` |
| `SyncPoolBuffer-8` (normal-sized) | `9.13 ns/op` | `9.58 ns/op` | +4.9% | `0 B/op`, `0 allocs` | Steady-state pooling unaffected |
| `ProxyChatCompletionJSON-8` | `40.71 ms/op` | `40.04 ms/op` | -1.6% | `~17.9 KB/op`, `84 allocs` | Dominated by mock worker simulated latency |
| `ProxyChatCompletionSSE-8` | `40.18 ms/op` | `40.01 ms/op` | -0.4% | `~20.6 KB/op`, `96 allocs` | Dominated by mock worker simulated latency |

> *These benchmarks measure Go gateway and scheduler overhead against in-process mock workers — they do **not** represent GPU or real LLM inference performance.*


### Frontend Dev Server

```bash
make web-install
make web-dev   # http://localhost:5175 (proxies /v1, /api, /health to localhost:8081)
```

---

## HTTP API Reference

### Gateway (`:8081`, `:8082`)
- `GET /health` — liveness response
- `GET /metrics` — Prometheus text exposition metrics (`0.0.4`)
- `POST /v1/chat/completions` — OpenAI-compatible JSON and SSE streaming (`stream: true`)
  - Optional headers: `X-Routing-Strategy` (`prefix-hash`, `round-robin`, `random`), `X-Priority: high`
- `GET /api/v1/metrics` — telemetry JSON snapshot
- `GET /api/v1/stream/metrics` — telemetry SSE stream
- `GET /api/v1/workers` — worker snapshot list (including `draining` and circuit-breaker state)
- `POST /api/v1/workers/toggle-failure` — simulate worker failure/recovery (`{"worker_id":"Worker-1","fail":true}`)
- `POST /api/v1/config/batcher` — update batcher config (`max_batch_size`, `batch_timeout_ms`)

### Membership Control Plane (`:8090`)
- `GET /health` — control-plane status and current `epoch`
- `GET /v1/membership/members` — list members with monotonic `revision` and `epoch`
- `PUT /v1/membership/members/{id}` — register/update member (`{"url":"...","max_concurrent":64,"is_mock":false,"draining":false}`)
- `POST /v1/membership/members/{id}/drain` — toggle draining state (`{"draining":true}`)
- `DELETE /v1/membership/members/{id}` — remove member
- `GET /v1/membership/watch?since=<rev>` — SSE watch stream (returns HTTP `410` if compacted)

### Synthetic Worker (`:9001`, `:9002`)
- `GET /health` — returns `200` (`"synthetic": true`) or `503` when in simulated failure mode
- `POST /v1/chat/completions` — synthetic JSON and SSE responses
- `POST /admin/fail` — toggle simulated failure mode (`{"fail":true}`)
