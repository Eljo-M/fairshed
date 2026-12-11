# FairShed Benchmarks

Every number in this document was measured directly by running `cmd/bench` in this repository. No numbers are simulated offline or extrapolated.

## Environment

- **OS / Kernel**: Linux 6.12.105+ x86_64
- **CPUs**: 2 vCPUs (`nproc = 2`)
- **Go Toolchain**: `go1.19.8 linux/amd64` (standard library only, zero third-party packages)

## Overload Ablation Workload

`cmd/bench` starts a real local `net/http` synthetic backend and reverse proxy over loopback for each of four strategies:

1. **Unprotected**: Plain `httputil.ReverseProxy` with no admission control.
2. **Static Token Bucket**: Global fixed rate limiter (`280 req/s`, burst `20`).
3. **Static Concurrency Cap**: Fixed global in-flight cap (`20` concurrent requests).
4. **FairShed**: Full adaptive stack (`MinLimit=7`, `MaxLimit=64`, `InitialLimit=18`, `WindowInterval=50ms`, `N=16` shards, `k=2` shards/tenant, `NoisyMultiplier=2.2`, 6-tier CoDel queue bank, 2 ms hiccup sampler).

### Traffic & Fault Profile

- **Duration**: 10 seconds per strategy (40 seconds total per full ablation).
- **Healthy Tenants**: 20 independent tenants (`tenant-01` through `tenant-20`), each sending 12 req/s (240 req/s aggregate) with a realistic priority mix: 25% `t0`, 25% `t1`, 30% `t2`, 10% `t3`, 5% `t4`, 5% `t5`.
- **Abusive Noisy Neighbor**: 1 tenant (`tenant-abusive`) sending 120 req/s (10x a single healthy tenant) during seconds 1.5 to 8.5, including 10% spoofed `t0` and 10% spoofed `t1` headers to verify fairness demotion.
- **Downstream DB Slowdown**: Baseline backend DB latency is 5 ms with 16 DB pool slots. From 30% to 75% of the run, an injected 5x DB slowdown raises service time to 25 ms and shrinks the effective DB pool knee to 7 concurrent slots (~280 req/s physical ceiling, while offered load is 360 req/s = 129% overload). DB pool waits exceeding 160 ms fail with HTTP 500; client timeout is 350 ms.

## Measured Results

### Run 1 (`go run ./cmd/bench -duration 10 -seed 20260401`)

| Strategy | Good-Tenant Avail (%) | t0 p50 (ms) | t0 p99 (ms) | Total Goodput (req/s) | Abusive-Tenant Shed (%) |
|---|---:|---:|---:|---:|---:|
| Unprotected | 84.87% | 5.82 | 180.12 | 267.70 | 19.05% |
| Static Token Bucket | 80.33% | 6.20 | 173.66 | 248.56 | 29.17% |
| Static Concurrency Cap | 85.20% | 6.05 | 163.27 | 266.53 | 21.43% |
| **FairShed** | **97.06%** | **6.66** | **45.75** | **261.31** | **61.31%** |

### Run 2 (`go run ./cmd/bench -duration 10 -seed 20260402`)

| Strategy | Good-Tenant Avail (%) | t0 p50 (ms) | t0 p99 (ms) | Total Goodput (req/s) | Abusive-Tenant Shed (%) |
|---|---:|---:|---:|---:|---:|
| Unprotected | 85.34% | 5.91 | 181.80 | 268.06 | 20.12% |
| Static Token Bucket | 78.70% | 6.57 | 183.41 | 248.71 | 24.52% |
| Static Concurrency Cap | 84.12% | 6.31 | 173.32 | 266.37 | 18.69% |
| **FairShed** | **96.30%** | **6.93** | **44.34** | **259.22** | **61.79%** |

## Analysis

1. **Good-Tenant Availability vs. Raw Goodput**: Unprotected reports slightly higher raw total goodput (`267.70 req/s` vs `261.31 req/s`) because it admits abusive traffic indiscriminately during non-saturated intervals and allows abusive requests to displace compliant tenants during the brownout. Measuring **good-tenant goodput** reveals the real impact: FairShed delivers ~233 req/s of compliant-tenant traffic (`97.06%` of 240 req/s), compared to ~204 req/s (`84.87%`) for Unprotected and ~193 req/s (`80.33%`) for Static Token Bucket.
2. **Survivorship Bias in `t0` p50**: Unprotected shows a slightly lower `t0` p50 (`5.82 ms` vs `6.66 ms`) because a large fraction of `t0` requests fail with HTTP 500 during the 25 ms DB slowdown and are excluded from the latency distribution of HTTP 200 responses. FairShed keeps `t0` requests succeeding straight through the 25 ms DB slowdown while cutting `t0` p99 by **3.94x to 4.10x** (`44.34-45.75 ms` vs `180.12-181.80 ms`).
3. **Why Static Limits Fail During Slowdowns**: A static token bucket tuned for normal traffic cannot adapt when downstream service time jumps 5x; it either sheds healthy `t0` traffic blindly or lets queue latency explode. A static concurrency cap of 20 prevents complete meltdown, but because 20 in-flight requests still exceed the degraded 7-slot DB knee by nearly 3x, queueing delay inflates `t0` p99 to `163-173 ms`.

## Reproducing

```bash
go run ./cmd/bench -duration 10 -seed 20260401
go run ./cmd/bench -duration 10 -seed 20260402
go run ./cmd/bench -duration 10 -seed 20260401 -json
```
