# FairShed

Priority-Aware Adaptive Load-Shedding and Multi-Tenant Admission Proxy in Go 1.19 (standard library only, zero external dependencies).

`FairShed` sits in front of latency-sensitive HTTP services and combines five production overload-control mechanisms into a single reverse proxy:

1. **Runtime Hiccup Sampler (`internal/controller/hiccup.go`)**: A 2 ms background scheduler jitter monitor that detects Go GC pauses, CPU starvation, and host scheduling stalls before request timeouts cascade.
2. **Little's Law + PID Concurrency Controller (`internal/controller/pid.go`)**: Dynamically adapts the in-flight concurrency ceiling between `min_limit` and `max_limit` using smoothed RTT gradients, anti-windup PID feedback with a stability deadband, Little's Law throughput estimation ($L = \lambda \cdot W$), and runtime hiccup pressure.
3. **Priority-Aware CoDel Queues (`internal/queue`)**: Six priority tiers (`t0` critical through `t5` batch/best-effort) backed by Nichols-Jacobson Controlled Delay (CoDel) sojourn-time AQM. Higher-priority traffic always dispatches first; under overload, lowest-priority requests are evicted first based on actual queue sojourn time rather than static queue depth.
4. **Multi-Tenant Fairness & Virtual Shuffle Sharding (`internal/tenant`, `internal/shard`)**: A sliding-window fairness tracker uses a median-anchored fair share to spot noisy neighbors exceeding their share during contention, while deterministic `k`-of-`N` virtual shuffle sharding (Power of `k` Choices) isolates each tenant to `k` virtual worker pools so a 10x abusive spike cannot exhaust capacity serving compliant tenants.
5. **Production Reverse Proxy, Shadow Mode & Fail-Open Guard (`internal/proxy`, `cmd/fairshed`)**: Full `net/http` reverse proxy supporting `X-Tenant-ID`, `X-Priority-Tier`, live JSON `/metrics`, `/healthz`, dark-launch shadow mode (logs would-be sheds without dropping), and a fail-open circuit breaker that bypasses admission control on internal faults.

## Architecture

```
                         +---------------------------------------------------+
                         |                 FairShed Proxy                    |
                         |                                                   |
Incoming HTTP ---------> |  1. Fail-Open Circuit Breaker                     |
  X-Tenant-ID            |  2. Sliding-Window Tenant Fairness Tracker        |
  X-Priority-Tier        |  3. k-of-N Virtual Shuffle Sharder (Power of k)   |
                         |  4. Little's Law + PID Concurrency Controller     | -----> Upstream
                         |       ^-- 2 ms Runtime Hiccup Sampler             |        Backend
                         |  5. 6-Tier Priority CoDel Queue Bank (t0 .. t5)   |
                         +---------------------------------------------------+
                                   |
                                   +--> GET /metrics (JSON telemetry)
                                   +--> GET /healthz (liveness check)
```

## Measured 4-Way Overload Ablation

Measured via `go run ./cmd/bench -duration 10 -seed 20260401` on Linux x86_64 (`go1.19.8`, 2 vCPUs). Workload: 20 healthy tenants at 12 req/s each (240 req/s) + 1 abusive 10x noisy-neighbor tenant at 120 req/s + an injected 5x downstream DB slowdown (5 ms -> 25 ms, degraded DB pool = 7 slots).

| Strategy | Good-Tenant Avail (%) | t0 p50 (ms) | t0 p99 (ms) | Total Goodput (req/s) | Abusive-Tenant Shed (%) |
|---|---:|---:|---:|---:|---:|
| Unprotected | 84.87% | 5.82 | 180.12 | 267.70 | 19.05% |
| Static Token Bucket | 80.33% | 6.20 | 173.66 | 248.56 | 29.17% |
| Static Concurrency Cap | 85.20% | 6.05 | 163.27 | 266.53 | 21.43% |
| **FairShed** | **97.06%** | **6.66** | **45.75** | **261.31** | **61.31%** |

Key takeaways:
- **+12.19 percentage points** higher good-tenant availability than Unprotected (`97.06%` vs `84.87%`) and **+16.73 percentage points** higher than a Static Token Bucket (`80.33%`).
- **3.94x lower `t0` p99 latency** than Unprotected (`45.75 ms` vs `180.12 ms`) and **3.57x lower** than a Static Concurrency Cap (`163.27 ms`).
- **3.22x higher abusive-tenant shedding** (`61.31%` vs `19.05%`) while preserving compliant-tenant throughput during the 5x DB brownout.

See [BENCHMARKS.md](BENCHMARKS.md) for multi-seed runs and methodology, and [POSTMORTEMS.md](POSTMORTEMS.md) for real tuning and concurrency bugs uncovered and fixed during development.

## Quickstart

### Run the Proxy

```bash
go run ./cmd/fairshed \
  -listen :8080 \
  -upstream http://127.0.0.1:9000 \
  -min-limit 4 \
  -max-limit 256 \
  -initial-limit 32 \
  -shards 16 \
  -shards-per-tenant 2 \
  -noisy-multiplier 2.2
```

Enable dark-launch shadow mode (evaluates full admission pipeline and logs `shadow_shed` events without dropping traffic):

```bash
go run ./cmd/fairshed -listen :8080 -upstream http://127.0.0.1:9000 -shadow
```

### Request & Response Headers

- Request `X-Tenant-ID`: Tenant identifier (defaults to `anonymous`).
- Request `X-Priority-Tier`: Criticality tier `t0` (critical) through `t5` (batch/best-effort); defaults to `t2`.
- Response `X-FairShed-Decision`: `admit`, `shed`, `shadow-shed`, or `fail-open`.
- Response `X-FairShed-Reason`: `noisy_neighbor`, `shard_saturated`, `codel_sojourn`, `pid_limit`, `queue_full`, or `internal_error`.
- Response `X-FairShed-Shard`: Assigned virtual shuffle shard index for admitted requests.
- Response `X-FairShed-Limit`: Current dynamic PID concurrency ceiling.
- Response `X-FairShed-Effective-Tier`: Effective tier after any noisy-neighbor demotion.

### Run Tests & Benchmarks

```bash
# Full test suite with Go race detector
make race

# Reproducible 4-way overload ablation harness
make bench

# Build binaries and clean up
make build && make clean
```

## License

MIT License (2026) - Eljo Mustafaj. See [LICENSE](LICENSE).
