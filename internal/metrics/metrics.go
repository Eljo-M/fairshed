package metrics

import (
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Eljo-M/fairshed/internal/queue"
)

// ShedReason identifies why FairShed rejected or shadow-flagged a request.
type ShedReason string

const (
	ReasonNone           ShedReason = ""
	ReasonPIDLimit       ShedReason = "pid_limit"
	ReasonCoDelSojourn   ShedReason = "codel_sojourn"
	ReasonNoisyNeighbor  ShedReason = "noisy_neighbor"
	ReasonShardSaturated ShedReason = "shard_saturated"
	ReasonQueueFull      ShedReason = "queue_full"
)

// latencyBucketBoundsMs defines upper bounds in milliseconds for the fixed histogram.
var latencyBucketBoundsMs = []float64{
	1, 2, 4, 6, 8, 10, 15, 20, 30, 40, 50, 75, 100, 150, 200, 300, 500, 750, 1000, 2000, 5000,
}

// Histogram tracks request latencies in fixed buckets with exact percentile estimation.
type Histogram struct {
	mu       sync.RWMutex
	counts   []uint64
	overflow uint64
	total    uint64
	sumMs    float64
	maxMs    float64
}

// NewHistogram constructs a new fixed-bucket millisecond histogram.
func NewHistogram() *Histogram {
	return &Histogram{
		counts: make([]uint64, len(latencyBucketBoundsMs)),
	}
}

// Observe records a latency duration.
func (h *Histogram) Observe(d time.Duration) {
	ms := float64(d.Nanoseconds()) / 1e6
	if ms < 0 {
		ms = 0
	}

	h.mu.Lock()
	h.total++
	h.sumMs += ms
	if ms > h.maxMs {
		h.maxMs = ms
	}
	placed := false
	for i, bound := range latencyBucketBoundsMs {
		if ms <= bound {
			h.counts[i]++
			placed = true
			break
		}
	}
	if !placed {
		h.overflow++
	}
	h.mu.Unlock()
}

// Percentile estimates the p-th percentile in [0, 100] in milliseconds.
func (h *Histogram) Percentile(p float64) float64 {
	h.mu.RLock()
	defer h.mu.RUnlock()

	if h.total == 0 {
		return 0
	}
	if p <= 0 {
		p = 0
	}
	if p >= 100 {
		return round2(h.maxMs)
	}

	target := uint64(math.Ceil((p / 100.0) * float64(h.total)))
	if target == 0 {
		target = 1
	}

	var cum uint64
	prevBound := 0.0
	for i, c := range h.counts {
		if cum+c >= target {
			bound := latencyBucketBoundsMs[i]
			if c == 0 {
				return round2(bound)
			}
			// Linear interpolation within the bucket.
			frac := float64(target-cum) / float64(c)
			est := prevBound + frac*(bound-prevBound)
			if est > h.maxMs {
				est = h.maxMs
			}
			return round2(est)
		}
		cum += c
		prevBound = latencyBucketBoundsMs[i]
	}
	return round2(h.maxMs)
}

// LatencySummary is the JSON-serializable summary of a Histogram.
type LatencySummary struct {
	Count uint64  `json:"count"`
	P50Ms float64 `json:"p50_ms"`
	P95Ms float64 `json:"p95_ms"`
	P99Ms float64 `json:"p99_ms"`
	MaxMs float64 `json:"max_ms"`
}

// Summary returns the p50/p95/p99/max snapshot.
func (h *Histogram) Summary() LatencySummary {
	h.mu.RLock()
	count := h.total
	maxMs := round2(h.maxMs)
	h.mu.RUnlock()
	if count == 0 {
		return LatencySummary{}
	}
	return LatencySummary{
		Count: count,
		P50Ms: h.Percentile(50),
		P95Ms: h.Percentile(95),
		P99Ms: h.Percentile(99),
		MaxMs: maxMs,
	}
}

// Snapshot represents all exported proxy telemetry for /metrics.
type Snapshot struct {
	TotalRequests    uint64            `json:"total_requests"`
	Admitted         uint64            `json:"admitted"`
	ShedTotal        uint64            `json:"shed_total"`
	ShadowWouldShed  uint64            `json:"shadow_would_shed"`
	FailOpenBypasses uint64            `json:"fail_open_bypasses"`
	UpstreamErrors   uint64            `json:"upstream_errors"`
	ShedByReason     map[string]uint64 `json:"shed_by_reason"`
	AdmittedByTier   map[string]uint64 `json:"admitted_by_tier"`
	ShedByTier       map[string]uint64 `json:"shed_by_tier"`
	OverallLatency   LatencySummary    `json:"overall_latency"`
	Tier0Latency     LatencySummary    `json:"t0_latency"`
}

// Registry aggregates atomic counters and latency histograms for FairShed.
type Registry struct {
	totalRequests    uint64
	admitted         uint64
	shedTotal        uint64
	shadowWouldShed  uint64
	failOpenBypasses uint64
	upstreamErrors   uint64

	shedPID   uint64
	shedCoDel uint64
	shedNoisy uint64
	shedShard uint64
	shedQFull uint64

	admittedByTier [queue.NumTiers]uint64
	shedByTier     [queue.NumTiers]uint64

	overallLatency *Histogram
	tier0Latency   *Histogram
}

// NewRegistry initializes a fresh telemetry registry.
func NewRegistry() *Registry {
	return &Registry{
		overallLatency: NewHistogram(),
		tier0Latency:   NewHistogram(),
	}
}

func (r *Registry) IncTotal()         { atomic.AddUint64(&r.totalRequests, 1) }
func (r *Registry) IncShadowShed()    { atomic.AddUint64(&r.shadowWouldShed, 1) }
func (r *Registry) IncFailOpen()      { atomic.AddUint64(&r.failOpenBypasses, 1) }
func (r *Registry) IncUpstreamError() { atomic.AddUint64(&r.upstreamErrors, 1) }

func (r *Registry) RecordAdmit(tier queue.Tier) {
	atomic.AddUint64(&r.admitted, 1)
	if tier >= 0 && tier < queue.NumTiers {
		atomic.AddUint64(&r.admittedByTier[tier], 1)
	}
}

func (r *Registry) RecordShed(tier queue.Tier, reason ShedReason) {
	atomic.AddUint64(&r.shedTotal, 1)
	if tier >= 0 && tier < queue.NumTiers {
		atomic.AddUint64(&r.shedByTier[tier], 1)
	}
	switch reason {
	case ReasonPIDLimit:
		atomic.AddUint64(&r.shedPID, 1)
	case ReasonCoDelSojourn:
		atomic.AddUint64(&r.shedCoDel, 1)
	case ReasonNoisyNeighbor:
		atomic.AddUint64(&r.shedNoisy, 1)
	case ReasonShardSaturated:
		atomic.AddUint64(&r.shedShard, 1)
	case ReasonQueueFull:
		atomic.AddUint64(&r.shedQFull, 1)
	}
}

func (r *Registry) ObserveLatency(tier queue.Tier, d time.Duration) {
	r.overallLatency.Observe(d)
	if tier == queue.Tier0 {
		r.tier0Latency.Observe(d)
	}
}

// Snapshot returns a consistent JSON-ready metrics snapshot.
func (r *Registry) Snapshot() Snapshot {
	admittedTier := make(map[string]uint64, queue.NumTiers)
	shedTier := make(map[string]uint64, queue.NumTiers)
	for i := queue.Tier0; i < queue.NumTiers; i++ {
		admittedTier[i.String()] = atomic.LoadUint64(&r.admittedByTier[i])
		shedTier[i.String()] = atomic.LoadUint64(&r.shedByTier[i])
	}

	return Snapshot{
		TotalRequests:    atomic.LoadUint64(&r.totalRequests),
		Admitted:         atomic.LoadUint64(&r.admitted),
		ShedTotal:        atomic.LoadUint64(&r.shedTotal),
		ShadowWouldShed:  atomic.LoadUint64(&r.shadowWouldShed),
		FailOpenBypasses: atomic.LoadUint64(&r.failOpenBypasses),
		UpstreamErrors:   atomic.LoadUint64(&r.upstreamErrors),
		ShedByReason: map[string]uint64{
			string(ReasonPIDLimit):       atomic.LoadUint64(&r.shedPID),
			string(ReasonCoDelSojourn):   atomic.LoadUint64(&r.shedCoDel),
			string(ReasonNoisyNeighbor):  atomic.LoadUint64(&r.shedNoisy),
			string(ReasonShardSaturated): atomic.LoadUint64(&r.shedShard),
			string(ReasonQueueFull):      atomic.LoadUint64(&r.shedQFull),
		},
		AdmittedByTier: admittedTier,
		ShedByTier:     shedTier,
		OverallLatency: r.overallLatency.Summary(),
		Tier0Latency:   r.tier0Latency.Summary(),
	}
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}
