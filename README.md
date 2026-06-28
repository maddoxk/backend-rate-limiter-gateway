# backend-rate-limiter-gateway

A reverse-proxy / API gateway in Go with **distributed rate limiting**. It supports two
algorithms — **token-bucket** and **sliding-window** — over a **pluggable store** (an in-process
in-memory store by default, Redis optional for multi-replica deployments), per-route
configuration, a middleware chain, structured logging, and Prometheus metrics.

[![CI](https://github.com/maddoxk/backend-rate-limiter-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/maddoxk/backend-rate-limiter-gateway/actions/workflows/ci.yml)
[![Pages](https://github.com/maddoxk/backend-rate-limiter-gateway/actions/workflows/pages.yml/badge.svg)](https://github.com/maddoxk/backend-rate-limiter-gateway/actions/workflows/pages.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

### 📊 Live benchmark dashboard → **https://maddoxk.github.io/backend-rate-limiter-gateway/**

The dashboard visualizes **real measured numbers** (not fabricated) — RPS, latency percentiles, and
the 429 rate under bursts — produced by the load driver in this repo running against the live gateway.

---

## Measured results

Captured by [`cmd/loadtest`](cmd/loadtest) driving the real gateway in-process (in-memory store,
Go 1.22, 12 vCPU, 30,000 requests per scenario at 200 concurrent workers). Raw data:
[`docs/results.json`](docs/results.json).

| Scenario | Algorithm | RPS | p50 | p95 | p99 | 429 % |
|---|---|--:|--:|--:|--:|--:|
| Single-client burst | token_bucket | **19,977** | 8.7 ms | 16.9 ms | 23.3 ms | 92.2% |
| Single-client overload | sliding_window | **23,243** | 8.0 ms | 14.2 ms | 18.1 ms | 99.3% |
| Single-client strict (20/s) | sliding_window | 22,887 | 8.2 ms | 14.2 ms | 18.0 ms | 99.9% |
| Multi-tenant (2,000 IPs) | token_bucket | 9,584 | 17.1 ms | 50.0 ms | 74.0 ms | 0.0% |
| Multi-tenant (2,000 IPs) | sliding_window | 8,918 | 19.0 ms | 51.8 ms | 70.8 ms | 0.0% |

**How to read this:** a single abusive client hammering a route is shed with 92–99.9% `429`s while
the gateway still sustains ~20–23k req/s of decision-making. When the same volume is spread across
2,000 distinct clients (each within its own limit), per-client isolation admits **100%** of traffic
(0% 429) — proving the limiter keys on the client, not the process.

> Numbers are from one machine and depend on hardware; reproduce them with the command below.

---

## Architecture

```mermaid
flowchart LR
  C[Clients] -->|HTTP| GW
  subgraph GW[API Gateway]
    direction TB
    L[Logging middleware] --> M[Metrics middleware] --> R[Rate-limit middleware] --> P[Reverse proxy]
  end
  R -->|Allow checks| ST{Pluggable Store}
  ST -->|default| MEM[(In-memory sharded map)]
  ST -->|optional| RDS[(Redis atomic Lua)]
  P -->|forward| UP[Upstream services]
  GW -->|/metrics| PROM[Prometheus]
```

Middleware order (outermost first): **logging → metrics → rate-limit → proxy**. Rejected requests
are still logged and counted. Key components:

| Package | Responsibility |
|---|---|
| `internal/limiter` | `Store` interface + `MemoryStore` & `RedisStore`; token-bucket & sliding-window algorithms; `Limiter` handles |
| `internal/config` | YAML loading, env overrides, per-route validation, store selection |
| `internal/proxy` | Reverse proxy + longest-prefix route matching |
| `internal/middleware` | Logging (slog), Prometheus metrics, rate-limit enforcement |
| `internal/metrics` | Prometheus counters/histograms |
| `cmd/gateway` | The gateway server |
| `cmd/upstream` | Tiny demo backend to proxy to |
| `cmd/loadtest` | Concurrent load driver that writes `results.json` |

### Pluggable store

The `Store` interface keeps the gateway backend-agnostic; each backend uses the right atomicity
primitive:

- **`MemoryStore`** (default) — a sharded, mutex-guarded in-process store (64 shards by default) with
  a background janitor that evicts idle keys. Zero external dependencies, so tests and local load
  runs are fully self-contained.
- **`RedisStore`** (optional) — each `Allow` runs as a single atomic **Lua script** (token-bucket via
  a hash + lazy refill; sliding-window via a sorted set log), so the limit is enforced correctly even
  across many gateway replicas sharing one Redis. Scripts are auto-reloaded on `NOSCRIPT`.

Both backends pass the same test suite, including a concurrency test asserting that exactly `limit`
requests are admitted when 200–300 goroutines race on a shared key.

### Algorithms

- **Token bucket** — smooth rate with burst tolerance. A bucket of `capacity` tokens refills at
  `rate_per_sec`; each request consumes one. Good for write-ish APIs that tolerate short bursts.
- **Sliding window** — precise count over a moving window using a timestamped log. Avoids the
  fixed-window boundary-burst problem. Good for strict quotas.

---

## Configuration

Routes match by **longest path prefix**. Example [`config.yaml`](config.yaml):

```yaml
listen: ":8080"
upstream: "http://localhost:9000"
store: "memory"            # "memory" (default) or "redis"
redis_addr: "localhost:6379"   # only used when store: redis
key_prefix: "rlgw"

routes:
  - path_prefix: "/api/tokens"
    algorithm: token_bucket
    capacity: 50            # burst size
    rate_per_sec: 200       # sustained refill / client

  - path_prefix: "/api/window"
    algorithm: sliding_window
    limit: 100              # max requests
    window: 1s              # per rolling second

  - path_prefix: "/api/strict"
    algorithm: sliding_window
    limit: 20
    window: 1s
```

Environment overrides: `LISTEN`, `UPSTREAM`, `STORE`, `REDIS_ADDR`.

The rate-limit key is the client IP (`X-Forwarded-For` aware). Responses carry
`X-RateLimit-Remaining`, and rejections return **HTTP 429** with a `Retry-After` header.

---

## How to run

### Tests

```bash
go test ./...          # both backends (in-memory + Redis-via-miniredis)
go test -race ./...    # with the race detector
```

### Run the gateway locally (no external services)

```bash
go build -o bin/upstream ./cmd/upstream && ./bin/upstream &      # demo backend on :9000
go build -o bin/gateway  ./cmd/gateway
STORE=memory UPSTREAM=http://localhost:9000 ./bin/gateway        # gateway on :8080

curl -i http://localhost:8080/api/tokens                         # 200, X-RateLimit-Remaining
#   hammer it to see 429s:
for i in $(seq 1 100); do curl -s -o /dev/null -w "%{http_code} " http://localhost:8080/api/strict; done
```

Metrics are exposed at `http://localhost:8080/metrics` (`gateway_requests_total`,
`gateway_request_duration_seconds`, `gateway_rate_limited_total`), health at `/healthz`.

### Reproduce the benchmark

```bash
go build -o bin/loadtest ./cmd/loadtest
./bin/loadtest -target http://localhost:8080 -out docs/results.json \
  -requests 30000 -concurrency 200 -backend memory
```

The dashboard at `docs/index.html` renders whatever is in `docs/results.json`.

### Optional: use Redis

```bash
docker compose up        # redis + upstream + gateway, gateway uses store=redis
# or point an existing gateway at Redis:
STORE=redis REDIS_ADDR=localhost:6379 ./bin/gateway
```

---

## Tech stack

Go 1.22 · `net/http/httputil` reverse proxy · `log/slog` structured logging ·
Prometheus (`client_golang`) · `redis/go-redis` + Lua · `miniredis` for tests ·
Chart.js + Mermaid static dashboard on GitHub Pages · GitHub Actions CI + Pages.

## License

MIT © 2026 Maddox Krape — see [LICENSE](LICENSE).
