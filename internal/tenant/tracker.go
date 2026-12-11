package tenant

import (
	"math"
	"sort"
	"sync"
	"time"
)

// Config configures the sliding-window per-tenant fairness tracker.
type Config struct {
	// Window is the total sliding observation window. Defaults to 1s.
	Window time.Duration
	// NumBuckets is the number of sub-buckets in the sliding window. Defaults to 10.
	NumBuckets int
	// NoisyMultiplier flags a tenant as a noisy neighbor when its request rate
	// exceeds NoisyMultiplier * fairShare. Defaults to 2.2.
	NoisyMultiplier float64
	// MinNoisyRPS is the minimum per-tenant RPS before noisy classification applies,
	// preventing false positives at very low traffic volumes. Defaults to 10.
	MinNoisyRPS float64
	// StaleTTL is the inactivity duration after which a tenant entry is evicted.
	StaleTTL time.Duration
}

// DefaultConfig returns production defaults for multi-tenant fairness tracking.
func DefaultConfig() Config {
	return Config{
		Window:          1 * time.Second,
		NumBuckets:      10,
		NoisyMultiplier: 2.2,
		MinNoisyRPS:     10.0,
		StaleTTL:        30 * time.Second,
	}
}

// Assessment is the per-request fairness verdict returned by the tracker.
type Assessment struct {
	TenantID         string  `json:"tenant_id"`
	RateRPS          float64 `json:"rate_rps"`
	FairShareRPS     float64 `json:"fair_share_rps"`
	ExcessRatio      float64 `json:"excess_ratio"`
	ActiveTenants    int     `json:"active_tenants"`
	InFlight         int64   `json:"in_flight"`
	IsNoisy          bool    `json:"is_noisy"`
	ExceedsFairQuota bool    `json:"exceeds_fair_quota"`
}

// TrackerSnapshot summarizes global multi-tenant state for /metrics.
type TrackerSnapshot struct {
	ActiveTenants int      `json:"active_tenants"`
	FairShareRPS  float64  `json:"fair_share_rps"`
	TotalRPS      float64  `json:"total_rps"`
	NoisyTenants  []string `json:"noisy_tenants"`
}

type tenantState struct {
	buckets        []uint64
	admittedBucket []uint64
	lastBucketIdx  int64
	lastSeen       time.Time
	inFlight       int64
}

// Tracker monitors per-tenant request rates and in-flight concurrency over a
// sliding time window to detect noisy neighbors during contention.
type Tracker struct {
	cfg        Config
	bucketDur  time.Duration
	mu         sync.Mutex
	tenants    map[string]*tenantState
	lastPruned time.Time
}

// NewTracker constructs a new sliding-window tenant fairness tracker.
func NewTracker(cfg Config) *Tracker {
	if cfg.Window <= 0 {
		cfg.Window = 1 * time.Second
	}
	if cfg.NumBuckets < 2 {
		cfg.NumBuckets = 10
	}
	if cfg.NoisyMultiplier <= 1.0 {
		cfg.NoisyMultiplier = 2.2
	}
	if cfg.MinNoisyRPS < 0 {
		cfg.MinNoisyRPS = 0
	}
	if cfg.StaleTTL <= 0 {
		cfg.StaleTTL = 30 * time.Second
	}
	bucketDur := cfg.Window / time.Duration(cfg.NumBuckets)
	if bucketDur <= 0 {
		bucketDur = 10 * time.Millisecond
	}
	return &Tracker{
		cfg:        cfg,
		bucketDur:  bucketDur,
		tenants:    make(map[string]*tenantState),
		lastPruned: time.Now(),
	}
}

// ObserveAndAssess records an incoming request for tenantID and evaluates its
// fairness standing relative to all currently active tenants.
func (t *Tracker) ObserveAndAssess(tenantID string, now time.Time, globalLimit int, underContention bool) Assessment {
	if tenantID == "" {
		tenantID = "anonymous"
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	curIdx := now.UnixNano() / t.bucketDur.Nanoseconds()
	st := t.getOrCreateLocked(tenantID, curIdx, now)
	t.advanceLocked(st, curIdx)
	slot := int(curIdx % int64(t.cfg.NumBuckets))
	if slot < 0 {
		slot += t.cfg.NumBuckets
	}
	st.buckets[slot]++
	st.lastSeen = now

	if now.Sub(t.lastPruned) >= t.cfg.Window {
		t.pruneStaleLocked(now)
		t.lastPruned = now
	}

	// Compute active tenant window totals.
	windowSec := t.cfg.Window.Seconds()
	rates := make([]float64, 0, len(t.tenants))
	var tenantReqs uint64
	var tenantAdmitted uint64

	for id, ts := range t.tenants {
		t.advanceLocked(ts, curIdx)
		sum := sumSlice(ts.buckets)
		if sum > 0 {
			r := float64(sum) / windowSec
			rates = append(rates, r)
			if id == tenantID {
				tenantReqs = sum
				tenantAdmitted = sumSlice(ts.admittedBucket)
			}
		}
	}

	active := len(rates)
	tenantRPS := float64(tenantReqs) / windowSec
	fairShare := computeFairShare(rates)

	excessRatio := 1.0
	if fairShare > 0 {
		excessRatio = tenantRPS / fairShare
	}

	isNoisy := active >= 2 &&
		tenantRPS >= t.cfg.MinNoisyRPS &&
		excessRatio >= t.cfg.NoisyMultiplier

	// Determine whether this request exceeds the tenant's fair-share admission quota
	// during contention. Both rate excess and concurrency share are considered.
	exceedsQuota := false
	if underContention && isNoisy {
		admittedRPS := float64(tenantAdmitted) / windowSec
		// During active contention, cap noisy neighbors strictly at 60% of fairShare
		// so abusive spikes cannot starve compliant tenants.
		fairCapRPS := math.Max(fairShare*0.60, 2.0)
		fairInFlight := int64(math.Max(1, math.Floor(float64(globalLimit)/float64(active))))
		if admittedRPS >= fairCapRPS || st.inFlight >= fairInFlight {
			exceedsQuota = true
		}
	}

	return Assessment{
		TenantID:         tenantID,
		RateRPS:          round2(tenantRPS),
		FairShareRPS:     round2(fairShare),
		ExcessRatio:      round2(excessRatio),
		ActiveTenants:    active,
		InFlight:         st.inFlight,
		IsNoisy:          isNoisy,
		ExceedsFairQuota: exceedsQuota,
	}
}

// MarkAdmitted records that a request for tenantID was admitted to upstream.
func (t *Tracker) MarkAdmitted(tenantID string, now time.Time) {
	if tenantID == "" {
		tenantID = "anonymous"
	}
	t.mu.Lock()
	curIdx := now.UnixNano() / t.bucketDur.Nanoseconds()
	st := t.getOrCreateLocked(tenantID, curIdx, now)
	t.advanceLocked(st, curIdx)
	slot := int(curIdx % int64(t.cfg.NumBuckets))
	if slot < 0 {
		slot += t.cfg.NumBuckets
	}
	st.admittedBucket[slot]++
	st.inFlight++
	t.mu.Unlock()
}

// MarkCompleted decrements the tenant's in-flight count when a request finishes.
func (t *Tracker) MarkCompleted(tenantID string) {
	if tenantID == "" {
		tenantID = "anonymous"
	}
	t.mu.Lock()
	if st, ok := t.tenants[tenantID]; ok && st.inFlight > 0 {
		st.inFlight--
	}
	t.mu.Unlock()
}

// Snapshot returns a point-in-time summary of active tenants and noisy neighbors.
func (t *Tracker) Snapshot(now time.Time) TrackerSnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()

	curIdx := now.UnixNano() / t.bucketDur.Nanoseconds()
	windowSec := t.cfg.Window.Seconds()

	type entry struct {
		id  string
		rps float64
	}
	active := make([]entry, 0, len(t.tenants))
	rates := make([]float64, 0, len(t.tenants))
	totalRPS := 0.0

	for id, ts := range t.tenants {
		t.advanceLocked(ts, curIdx)
		sum := sumSlice(ts.buckets)
		if sum > 0 {
			r := float64(sum) / windowSec
			active = append(active, entry{id: id, rps: r})
			rates = append(rates, r)
			totalRPS += r
		}
	}

	fairShare := computeFairShare(rates)
	noisy := make([]string, 0)
	if len(active) >= 2 && fairShare > 0 {
		for _, e := range active {
			if e.rps >= t.cfg.MinNoisyRPS && e.rps/fairShare >= t.cfg.NoisyMultiplier {
				noisy = append(noisy, e.id)
			}
		}
		sort.Strings(noisy)
	}

	return TrackerSnapshot{
		ActiveTenants: len(active),
		FairShareRPS:  round2(fairShare),
		TotalRPS:      round2(totalRPS),
		NoisyTenants:  noisy,
	}
}

func (t *Tracker) getOrCreateLocked(id string, curIdx int64, now time.Time) *tenantState {
	st, ok := t.tenants[id]
	if !ok {
		st = &tenantState{
			buckets:        make([]uint64, t.cfg.NumBuckets),
			admittedBucket: make([]uint64, t.cfg.NumBuckets),
			lastBucketIdx:  curIdx,
			lastSeen:       now,
		}
		t.tenants[id] = st
	}
	return st
}

func (t *Tracker) advanceLocked(st *tenantState, curIdx int64) {
	diff := curIdx - st.lastBucketIdx
	if diff <= 0 {
		return
	}
	n := int64(t.cfg.NumBuckets)
	if diff >= n {
		for i := range st.buckets {
			st.buckets[i] = 0
			st.admittedBucket[i] = 0
		}
	} else {
		for step := int64(1); step <= diff; step++ {
			idx := int((st.lastBucketIdx + step) % n)
			if idx < 0 {
				idx += t.cfg.NumBuckets
			}
			st.buckets[idx] = 0
			st.admittedBucket[idx] = 0
		}
	}
	st.lastBucketIdx = curIdx
}

func (t *Tracker) pruneStaleLocked(now time.Time) {
	for id, st := range t.tenants {
		if st.inFlight == 0 && now.Sub(st.lastSeen) > t.cfg.StaleTTL {
			delete(t.tenants, id)
		}
	}
}

// computeFairShare uses the median rate when >= 3 tenants are active so a single
// 10x abusive neighbor cannot drag the mean upward and disguise its own excess.
func computeFairShare(rates []float64) float64 {
	n := len(rates)
	if n == 0 {
		return 0
	}
	if n == 1 {
		return rates[0]
	}
	sorted := make([]float64, n)
	copy(sorted, rates)
	sort.Float64s(sorted)
	if n >= 3 {
		mid := n / 2
		if n%2 == 1 {
			return sorted[mid]
		}
		return (sorted[mid-1] + sorted[mid]) / 2.0
	}
	// With 2 tenants, use the lower of the two so a 10x abuser is still caught.
	return sorted[0]
}

func sumSlice(s []uint64) uint64 {
	var total uint64
	for _, v := range s {
		total += v
	}
	return total
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}
