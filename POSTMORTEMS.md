# Engineering Postmortems

This log documents three real overload-control, tuning, and correctness bugs uncovered during benchmark testing and fixed in `FairShed`.

---

## Postmortem 1: Shard-Cap Starvation of Compliant Tenants Under PID Contraction

### Symptom
During the initial 4-way ablation run (`cmd/bench -duration 8`), `FairShed` cut `t0` p99 latency from `187.73 ms` to `49.41 ms` and shed `78.18%` of abusive traffic, but good-tenant availability plateaued at `83.68%` instead of >95%.

### Root Cause
Two coupled design choices interacted poorly when the PID controller contracted `globalLimit` during the 5x DB slowdown:

1. `ShuffleSharder.PerShardCap(globalLimit)` scaled down to `1` slot per shard when `globalLimit` contracted to `5-6`.
2. In `internal/proxy/proxy.go`, any request that saw `shardOK == false` was immediately fast-shed with `ReasonShardSaturated` before entering the Priority CoDel queue. A compliant `t0` tenant that briefly issued 2 overlapping requests during a 25 ms DB brownout (or overlapped 1 shard with `tenant-abusive`) was immediately dropped instead of waiting a few milliseconds in the priority queue.
3. Simultaneously, the noisy-neighbor quota allowed `tenant-abusive` to retain `fairShare * NoisyMultiplier * 0.65` (~1.43x fair share) during contention, consuming degraded DB slots needed by compliant tenants.

### Fix
1. Updated `safeAdmit` in `internal/proxy/proxy.go` so only noisy neighbors (`assess.IsNoisy`) and low-priority batch traffic (`t4`/`t5`) fast-shed on `ReasonShardSaturated`. Compliant interactive traffic (`t0`-`t3`) enters the Priority CoDel queue and dispatches as soon as a slot frees.
2. Tightened the contention-time quota for flagged noisy neighbors in `internal/tenant/tracker.go` from `fairShare * NoisyMultiplier * 0.65` down to `fairShare * 0.60`.

### Measured Impact
Good-tenant availability rose from **`83.68%`** to **`96.30%-97.06%`** across deterministic seeds while keeping `t0` p99 at **`44.34-45.75 ms`** (nearly 4x lower than Unprotected).

---

## Postmortem 2: Fake-Zero RTT Baseline Pollution & Sustained Brownout Pinning

### Symptom
Under rapid queue wakeups when a lower-priority request failed shard re-acquisition after leaving the CoDel queue, the PID controller's `minRTT` baseline stayed artificially anchored to `MinRTTFloor` (`2 ms`), and during a 5x downstream DB slowdown (`5 ms -> 25 ms`), the concurrency limit pinned rigidly at `MinLimit` for the entire brownout.

### Root Cause
1. **Fake-zero RTT pollution**: When a woken request failed shard acquisition before forwarding upstream, `internal/proxy/proxy.go` called `p.ctrl.Release(0, false)`. `Release` clamped `0` to `MinRTTFloor` (`2 ms`) and fed it into `RecordSample`, dragging `minRTTNs` down to `2 ms` even when the real unloaded backend took `5 ms`.
2. **Slow brownout baseline adaptation**: With `MinRTTDecayPerWindow = 0.004` (0.4% per 50 ms window), a legitimate 5x shift in downstream DB latency kept `targetRTT` far below actual service time for >20 seconds, causing `rawErr` to saturate at `-1.5` and under-utilize healthy DB slots.

### Fix
1. Added `ConcurrencyController.CancelAcquire()` in `internal/controller/pid.go` to decrement `inFlight` atomically without recording a synthetic RTT sample, and replaced the aborted-slot `Release(0, false)` call in `internal/proxy/proxy.go`.
2. Accelerated upward `minRTT` decay by 3x inside `stepLocked` whenever `ewmaRTT > 2.5 * minRTT`, allowing the PID + Little's Law blend to track sustained brownouts smoothly without oscillating.

### Verification
Verified with `TestPIDContractsOnLatencySpikeAndRecovers` and `TestPIDStabilityNoOscillation` under `go test -race ./...`.

---

## Postmortem 3: Arithmetic-Mean Fair-Share Masking Under Extreme Noisy Neighbors

### Symptom
When testing small tenant counts (2 to 5 active tenants) alongside a single 10x-50x abusive tenant, computing `fairShare = totalRPS / activeTenants` allowed the abusive tenant to inflate the group mean enough to delay or evade `NoisyMultiplier` detection.

### Root Cause
Arithmetic mean is non-robust to single-point outliers: with 4 healthy tenants at `10 req/s` and 1 abuser at `100 req/s`, the mean is `(40 + 100) / 5 = 28 req/s`, which drops the abuser's apparent ratio from `10.0x` down to `3.57x` (and with 2 tenants at `10` and `50`, the mean is `30`, yielding only `1.67x`, which completely evades a `2.2x` threshold).

### Fix
Replaced arithmetic-mean fair share in `internal/tenant/tracker.go` (`computeFairShare`) with a **median** across active tenant rates when `active >= 3` and the lower tenant rate when `active == 2`. A single whale tenant sending 500 req/s can no longer shift the fair-share baseline.

### Verification
Added `TestTrackerFairShareResistantToSingleAbuser` confirming that a 500 req/s abuser alongside 5 tenants at 10 req/s leaves `FairShareRPS` anchored at `10.0 req/s` and immediately flags only the abuser.
