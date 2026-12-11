package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Eljo-M/fairshed/internal/proxy"
	"github.com/Eljo-M/fairshed/internal/queue"
)

// BenchConfig defines parameters for the 4-way overload ablation harness.
type BenchConfig struct {
	Duration          time.Duration
	HealthyTenants    int
	HealthyRPS        float64
	AbusiveMultiplier float64
	BaselineDBMs      float64
	SlowdownMult      float64
	NormalDBSlots     int
	SlowdownDBSlots   int
	SlowdownStartFrac float64
	SlowdownEndFrac   float64
	ClientTimeout     time.Duration
	Seed              int64
}

// StrategyResult holds measured metrics for one strategy in the 4-way ablation.
type StrategyResult struct {
	Strategy        string  `json:"strategy"`
	GoodSent        int64   `json:"good_sent"`
	GoodSucceeded   int64   `json:"good_succeeded"`
	GoodAvailPct    float64 `json:"good_availability_pct"`
	T0P50Ms         float64 `json:"t0_p50_ms"`
	T0P99Ms         float64 `json:"t0_p99_ms"`
	TotalGoodputRPS float64 `json:"total_goodput_rps"`
	AbusiveSent     int64   `json:"abusive_sent"`
	AbusiveShed     int64   `json:"abusive_shed"`
	AbusiveShedPct  float64 `json:"abusive_shed_pct"`
	ElapsedSec      float64 `json:"elapsed_sec"`
}

// syntheticBackend simulates a downstream HTTP service backed by a bounded DB
// connection pool that suffers a 5x slowdown during the middle of the run.
type syntheticBackend struct {
	cfg       BenchConfig
	startTime time.Time
	mu        sync.Mutex
	inFlight  int
	cond      *sync.Cond
	rngMu     sync.Mutex
	rng       *rand.Rand
}

func newSyntheticBackend(cfg BenchConfig, seed int64) *syntheticBackend {
	b := &syntheticBackend{
		cfg:       cfg,
		startTime: time.Now(),
		rng:       rand.New(rand.NewSource(seed)),
	}
	b.cond = sync.NewCond(&b.mu)
	return b
}

func (b *syntheticBackend) inSlowdown(now time.Time) bool {
	frac := now.Sub(b.startTime).Seconds() / b.cfg.Duration.Seconds()
	return frac >= b.cfg.SlowdownStartFrac && frac <= b.cfg.SlowdownEndFrac
}

func (b *syntheticBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	slow := b.inSlowdown(now)
	maxSlots := b.cfg.NormalDBSlots
	baseMs := b.cfg.BaselineDBMs
	if slow {
		maxSlots = b.cfg.SlowdownDBSlots
		baseMs = b.cfg.BaselineDBMs * b.cfg.SlowdownMult
	}

	// Acquire a DB pool slot; reject with 500 if pool wait exceeds 160ms
	// (simulating DB connection pool exhaustion under overload).
	deadline := now.Add(160 * time.Millisecond)
	b.mu.Lock()
	for b.inFlight >= maxSlots {
		if time.Now().After(deadline) || r.Context().Err() != nil {
			b.mu.Unlock()
			http.Error(w, "db connection pool exhausted", http.StatusInternalServerError)
			return
		}
		// Wake periodically to check deadline without busy spinning.
		done := make(chan struct{})
		go func() {
			timer := time.NewTimer(5 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
				b.cond.Broadcast()
			case <-done:
			}
		}()
		b.cond.Wait()
		close(done)
	}
	b.inFlight++
	active := b.inFlight
	b.mu.Unlock()

	defer func() {
		b.mu.Lock()
		b.inFlight--
		b.cond.Signal()
		b.mu.Unlock()
	}()

	// Add slight realistic jitter (+/- 15%) and minor contention penalty near saturation.
	b.rngMu.Lock()
	jitter := 0.85 + 0.30*b.rng.Float64()
	b.rngMu.Unlock()

	contention := 1.0
	if active > maxSlots-2 && maxSlots > 2 {
		contention = 1.15
	}
	svcDur := time.Duration(baseMs * jitter * contention * float64(time.Millisecond))

	timer := time.NewTimer(svcDur)
	defer timer.Stop()
	select {
	case <-r.Context().Done():
		return
	case <-timer.C:
	}

	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// staticTokenBucketProxy enforces a fixed global RPS limit (Strategy 2).
type staticTokenBucketProxy struct {
	next       http.Handler
	rate       float64
	burst      float64
	mu         sync.Mutex
	tokens     float64
	lastRefill time.Time
}

func newStaticTokenBucketProxy(upstream *url.URL, rate, burst float64) http.Handler {
	rp := newSimpleReverseProxy(upstream)
	return &staticTokenBucketProxy{
		next:       rp,
		rate:       rate,
		burst:      burst,
		tokens:     burst,
		lastRefill: time.Now(),
	}
}

func (s *staticTokenBucketProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	s.mu.Lock()
	elapsed := now.Sub(s.lastRefill).Seconds()
	s.tokens = math.Min(s.burst, s.tokens+elapsed*s.rate)
	s.lastRefill = now
	if s.tokens < 1.0 {
		s.mu.Unlock()
		http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
		return
	}
	s.tokens -= 1.0
	s.mu.Unlock()
	s.next.ServeHTTP(w, r)
}

// staticConcurrencyProxy enforces a fixed global in-flight cap (Strategy 3).
type staticConcurrencyProxy struct {
	next     http.Handler
	cap      int64
	inFlight int64
}

func newStaticConcurrencyProxy(upstream *url.URL, cap int) http.Handler {
	return &staticConcurrencyProxy{
		next: newSimpleReverseProxy(upstream),
		cap:  int64(cap),
	}
}

func (s *staticConcurrencyProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	for {
		cur := atomic.LoadInt64(&s.inFlight)
		if cur >= s.cap {
			http.Error(w, "concurrency cap reached", http.StatusServiceUnavailable)
			return
		}
		if atomic.CompareAndSwapInt64(&s.inFlight, cur, cur+1) {
			break
		}
	}
	defer atomic.AddInt64(&s.inFlight, -1)
	s.next.ServeHTTP(w, r)
}

func newSimpleReverseProxy(upstream *url.URL) http.Handler {
	rp := httputil.NewSingleHostReverseProxy(upstream)
	rp.Transport = &http.Transport{
		MaxIdleConns:        512,
		MaxIdleConnsPerHost: 512,
		IdleConnTimeout:     60 * time.Second,
	}
	return rp
}

func runStrategy(name string, cfg BenchConfig, makeHandler func(*url.URL) (http.Handler, func())) StrategyResult {
	backend := newSyntheticBackend(cfg, cfg.Seed)
	backendSrv := httptest.NewServer(backend)
	defer backendSrv.Close()

	upstreamURL, _ := url.Parse(backendSrv.URL)
	handler, cleanup := makeHandler(upstreamURL)
	defer cleanup()

	proxySrv := httptest.NewServer(handler)
	defer proxySrv.Close()

	client := &http.Client{
		Timeout: cfg.ClientTimeout,
		Transport: &http.Transport{
			MaxIdleConns:        512,
			MaxIdleConnsPerHost: 512,
			IdleConnTimeout:     30 * time.Second,
		},
	}

	var (
		goodSent      int64
		goodOK        int64
		abusiveSent   int64
		abusiveOK     int64
		abusiveShed   int64
		t0LatMu       sync.Mutex
		t0LatenciesMs = make([]float64, 0, 2048)
	)

	start := time.Now()
	end := start.Add(cfg.Duration)

	var wg sync.WaitGroup

	// Spawn 20 healthy tenant generators.
	for i := 0; i < cfg.HealthyTenants; i++ {
		tenantID := fmt.Sprintf("tenant-%02d", i+1)
		tenantSeed := cfg.Seed + int64(i+1)*101
		wg.Add(1)
		go func(tid string, seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			interval := time.Duration(float64(time.Second) / cfg.HealthyRPS)
			// Stagger initial start to avoid artificial synchronized burst.
			time.Sleep(time.Duration(rng.Int63n(int64(interval))))
			ticker := time.NewTicker(interval)
			defer ticker.Stop()

			var reqWg sync.WaitGroup
			for now := range ticker.C {
				if now.After(end) {
					break
				}
				tier := pickHealthyTier(rng)
				reqWg.Add(1)
				go func(t queue.Tier) {
					defer reqWg.Done()
					atomic.AddInt64(&goodSent, 1)
					reqStart := time.Now()
					req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, proxySrv.URL+"/api/v1/work", nil)
					req.Header.Set(proxy.HeaderTenantID, tid)
					req.Header.Set(proxy.HeaderPriorityTier, t.String())
					resp, err := client.Do(req)
					latMs := float64(time.Since(reqStart).Nanoseconds()) / 1e6
					if err == nil {
						_, _ = io.Copy(io.Discard, resp.Body)
						_ = resp.Body.Close()
						if resp.StatusCode == http.StatusOK {
							atomic.AddInt64(&goodOK, 1)
							if t == queue.Tier0 {
								t0LatMu.Lock()
								t0LatenciesMs = append(t0LatenciesMs, latMs)
								t0LatMu.Unlock()
							}
						}
					}
				}(tier)
			}
			reqWg.Wait()
		}(tenantID, tenantSeed)
	}

	// Spawn 1 abusive 10x noisy-neighbor tenant during the overload window.
	wg.Add(1)
	go func() {
		defer wg.Done()
		rng := rand.New(rand.NewSource(cfg.Seed + 9999))
		abusiveRPS := cfg.HealthyRPS * cfg.AbusiveMultiplier
		interval := time.Duration(float64(time.Second) / abusiveRPS)
		spikeStart := start.Add(time.Duration(float64(cfg.Duration) * 0.15))
		spikeEnd := start.Add(time.Duration(float64(cfg.Duration) * 0.85))

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		var reqWg sync.WaitGroup
		for now := range ticker.C {
			if now.After(end) {
				break
			}
			if now.Before(spikeStart) || now.After(spikeEnd) {
				continue
			}
			tier := pickAbusiveTier(rng)
			reqWg.Add(1)
			go func(t queue.Tier) {
				defer reqWg.Done()
				atomic.AddInt64(&abusiveSent, 1)
				req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, proxySrv.URL+"/api/v1/work", nil)
				req.Header.Set(proxy.HeaderTenantID, "tenant-abusive")
				req.Header.Set(proxy.HeaderPriorityTier, t.String())
				resp, err := client.Do(req)
				if err != nil {
					atomic.AddInt64(&abusiveShed, 1)
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					atomic.AddInt64(&abusiveOK, 1)
				} else {
					atomic.AddInt64(&abusiveShed, 1)
				}
			}(tier)
		}
		reqWg.Wait()
	}()

	wg.Wait()
	elapsed := time.Since(start).Seconds()

	goodAvail := 0.0
	if goodSent > 0 {
		goodAvail = 100.0 * float64(goodOK) / float64(goodSent)
	}
	abusiveShedPct := 0.0
	if abusiveSent > 0 {
		abusiveShedPct = 100.0 * float64(abusiveShed) / float64(abusiveSent)
	}

	sort.Float64s(t0LatenciesMs)
	p50 := percentileSlice(t0LatenciesMs, 50)
	p99 := percentileSlice(t0LatenciesMs, 99)
	goodput := float64(goodOK+abusiveOK) / elapsed

	return StrategyResult{
		Strategy:        name,
		GoodSent:        goodSent,
		GoodSucceeded:   goodOK,
		GoodAvailPct:    round2(goodAvail),
		T0P50Ms:         round2(p50),
		T0P99Ms:         round2(p99),
		TotalGoodputRPS: round2(goodput),
		AbusiveSent:     abusiveSent,
		AbusiveShed:     abusiveShed,
		AbusiveShedPct:  round2(abusiveShedPct),
		ElapsedSec:      round2(elapsed),
	}
}

func pickHealthyTier(rng *rand.Rand) queue.Tier {
	r := rng.Intn(100)
	switch {
	case r < 25:
		return queue.Tier0
	case r < 50:
		return queue.Tier1
	case r < 80:
		return queue.Tier2
	case r < 90:
		return queue.Tier3
	case r < 95:
		return queue.Tier4
	default:
		return queue.Tier5
	}
}

func pickAbusiveTier(rng *rand.Rand) queue.Tier {
	r := rng.Intn(100)
	switch {
	case r < 10:
		return queue.Tier0 // Spoofed high priority to test noisy-neighbor demotion
	case r < 20:
		return queue.Tier1
	case r < 45:
		return queue.Tier2
	case r < 65:
		return queue.Tier3
	case r < 85:
		return queue.Tier4
	default:
		return queue.Tier5
	}
}

func percentileSlice(sorted []float64, p float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	idx := int(math.Ceil((p/100.0)*float64(n))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	return sorted[idx]
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func main() {
	durationSec := flag.Int("duration", 10, "Duration in seconds for each strategy run")
	seed := flag.Int64("seed", 20260401, "Deterministic RNG seed")
	jsonOut := flag.Bool("json", false, "Emit JSON output instead of Markdown table")
	flag.Parse()

	cfg := BenchConfig{
		Duration:          time.Duration(*durationSec) * time.Second,
		HealthyTenants:    20,
		HealthyRPS:        12.0, // 20 * 12 = 240 req/s healthy traffic
		AbusiveMultiplier: 10.0, // 120 req/s abusive tenant (10x single healthy tenant)
		BaselineDBMs:      5.0,
		SlowdownMult:      5.0, // 5x DB slowdown -> 25ms service time
		NormalDBSlots:     16,
		SlowdownDBSlots:   7, // 7 / 0.025s = 280 req/s degraded capacity (offered = 360 req/s = 129%)
		SlowdownStartFrac: 0.30,
		SlowdownEndFrac:   0.75,
		ClientTimeout:     350 * time.Millisecond,
		Seed:              *seed,
	}

	results := make([]StrategyResult, 0, 4)

	// 1. Unprotected
	results = append(results, runStrategy("Unprotected", cfg, func(u *url.URL) (http.Handler, func()) {
		return newSimpleReverseProxy(u), func() {}
	}))

	// 2. Static Token Bucket (global 280 req/s, burst 20)
	results = append(results, runStrategy("Static Token Bucket", cfg, func(u *url.URL) (http.Handler, func()) {
		h := newStaticTokenBucketProxy(u, 280, 20)
		return h, func() {}
	}))

	// 3. Static Concurrency Cap (fixed 20 in-flight)
	results = append(results, runStrategy("Static Concurrency Cap", cfg, func(u *url.URL) (http.Handler, func()) {
		h := newStaticConcurrencyProxy(u, 20)
		return h, func() {}
	}))

	// 4. FairShed (full adaptive stack)
	results = append(results, runStrategy("FairShed", cfg, func(u *url.URL) (http.Handler, func()) {
		pcfg := proxy.DefaultConfig(u)
		pcfg.PID.MinLimit = 7
		pcfg.PID.MaxLimit = 64
		pcfg.PID.InitialLimit = 18
		pcfg.PID.WindowInterval = 50 * time.Millisecond
		pcfg.Shard.TotalShards = 16
		pcfg.Shard.ShardsPerTenant = 2
		pcfg.Tenant.NoisyMultiplier = 2.2
		pcfg.Tenant.MinNoisyRPS = 15.0
		p, err := proxy.New(pcfg)
		if err != nil {
			panic(err)
		}
		return p, p.Close
	}))

	if *jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(results)
		return
	}

	fmt.Printf("FairShed 4-Way Overload Ablation (duration=%ds/strategy, 20 healthy tenants @ %.0f req/s each + 1 abusive 10x tenant @ %.0f req/s + 5x DB slowdown)\n\n",
		*durationSec, cfg.HealthyRPS, cfg.HealthyRPS*cfg.AbusiveMultiplier)
	fmt.Println("| Strategy | Good-Tenant Avail (%) | t0 p50 (ms) | t0 p99 (ms) | Total Goodput (req/s) | Abusive-Tenant Shed (%) |")
	fmt.Println("|---|---:|---:|---:|---:|---:|")
	for _, r := range results {
		fmt.Printf("| %s | %.2f%% | %.2f | %.2f | %.2f | %.2f%% |\n",
			r.Strategy, r.GoodAvailPct, r.T0P50Ms, r.T0P99Ms, r.TotalGoodputRPS, r.AbusiveShedPct)
	}
}
