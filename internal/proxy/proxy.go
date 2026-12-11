package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/Eljo-M/fairshed/internal/controller"
	"github.com/Eljo-M/fairshed/internal/metrics"
	"github.com/Eljo-M/fairshed/internal/queue"
	"github.com/Eljo-M/fairshed/internal/shard"
	"github.com/Eljo-M/fairshed/internal/tenant"
)

const (
	HeaderTenantID      = "X-Tenant-ID"
	HeaderPriorityTier  = "X-Priority-Tier"
	HeaderDecision      = "X-FairShed-Decision"
	HeaderReason        = "X-FairShed-Reason"
	HeaderShard         = "X-FairShed-Shard"
	HeaderLimit         = "X-FairShed-Limit"
	HeaderEffectiveTier = "X-FairShed-Effective-Tier"
)

// Config aggregates configuration for all FairShed subsystems.
type Config struct {
	Upstream        *url.URL
	ShadowMode      bool
	Logger          *log.Logger
	Transport       http.RoundTripper
	PID             controller.PIDConfig
	Hiccup          controller.HiccupConfig
	Queue           queue.PriorityQueueConfig
	Tenant          tenant.Config
	Shard           shard.Config
	Breaker         BreakerConfig
	PruneInterval   time.Duration
	InjectPanicHook func() // Optional test hook to verify fail-open circuit breaker
}

// DefaultConfig returns production defaults for FairShed targeting upstream.
func DefaultConfig(upstream *url.URL) Config {
	return Config{
		Upstream:      upstream,
		ShadowMode:    false,
		PID:           controller.DefaultPIDConfig(),
		Hiccup:        controller.DefaultHiccupConfig(),
		Queue:         queue.DefaultPriorityQueueConfig(),
		Tenant:        tenant.DefaultConfig(),
		Shard:         shard.DefaultConfig(),
		Breaker:       DefaultBreakerConfig(),
		PruneInterval: 10 * time.Millisecond,
	}
}

// FullMetricsSnapshot is the JSON payload served on GET /metrics.
type FullMetricsSnapshot struct {
	ShadowMode bool                          `json:"shadow_mode"`
	Proxy      metrics.Snapshot              `json:"proxy"`
	Controller controller.ControllerSnapshot `json:"controller"`
	Queue      queue.QueueSnapshot           `json:"queue"`
	Tenants    tenant.TrackerSnapshot        `json:"tenants"`
	Shards     shard.PoolSnapshot            `json:"shards"`
	Breaker    BreakerSnapshot               `json:"breaker"`
}

// Proxy is the priority-aware adaptive load-shedding and multi-tenant admission reverse proxy.
type Proxy struct {
	cfg     Config
	rp      *httputil.ReverseProxy
	hiccup  *controller.HiccupSampler
	ctrl    *controller.ConcurrencyController
	pq      *queue.PriorityCoDelQueue
	tenants *tenant.Tracker
	sharder *shard.ShuffleSharder
	breaker *FailOpenBreaker
	reg     *metrics.Registry
	logger  *log.Logger

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// New constructs and starts a FairShed reverse proxy.
func New(cfg Config) (*Proxy, error) {
	if cfg.Upstream == nil {
		return nil, errors.New("fairshed: upstream URL is required")
	}
	if cfg.PruneInterval <= 0 {
		cfg.PruneInterval = 10 * time.Millisecond
	}

	transport := cfg.Transport
	if transport == nil {
		transport = &http.Transport{
			MaxIdleConns:        512,
			MaxIdleConnsPerHost: 512,
			IdleConnTimeout:     60 * time.Second,
			DisableCompression:  false,
		}
	}

	rp := httputil.NewSingleHostReverseProxy(cfg.Upstream)
	rp.Transport = transport
	rp.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		if errors.Is(err, context.Canceled) {
			w.WriteHeader(499)
			return
		}
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("upstream error\n"))
	}

	hiccup := controller.NewHiccupSampler(cfg.Hiccup)
	ctrl := controller.NewConcurrencyController(cfg.PID, hiccup)
	pq := queue.NewPriorityCoDelQueue(cfg.Queue)
	tenants := tenant.NewTracker(cfg.Tenant)
	sharder := shard.NewShuffleSharder(cfg.Shard)
	breaker := NewFailOpenBreaker(cfg.Breaker)
	reg := metrics.NewRegistry()

	p := &Proxy{
		cfg:     cfg,
		rp:      rp,
		hiccup:  hiccup,
		ctrl:    ctrl,
		pq:      pq,
		tenants: tenants,
		sharder: sharder,
		breaker: breaker,
		reg:     reg,
		logger:  cfg.Logger,
		stopCh:  make(chan struct{}),
	}

	p.wg.Add(1)
	go p.pruneLoop()
	return p, nil
}

func (p *Proxy) pruneLoop() {
	defer p.wg.Done()
	ticker := time.NewTicker(p.cfg.PruneInterval)
	defer ticker.Stop()
	for {
		select {
		case <-p.stopCh:
			return
		case now := <-ticker.C:
			p.pq.PruneExpired(now)
		}
	}
}

// Close stops background goroutines (hiccup sampler and queue pruner).
func (p *Proxy) Close() {
	p.stopOnce.Do(func() {
		close(p.stopCh)
	})
	p.wg.Wait()
	p.hiccup.Stop()
}

// MetricsSnapshot returns the live observability snapshot.
func (p *Proxy) MetricsSnapshot() FullMetricsSnapshot {
	return FullMetricsSnapshot{
		ShadowMode: p.cfg.ShadowMode,
		Proxy:      p.reg.Snapshot(),
		Controller: p.ctrl.Snapshot(),
		Queue:      p.pq.Snapshot(),
		Tenants:    p.tenants.Snapshot(time.Now()),
		Shards:     p.sharder.Snapshot(),
		Breaker:    p.breaker.Snapshot(),
	}
}

// Breaker returns the internal fail-open circuit breaker (useful for operator kill-switch or tests).
func (p *Proxy) Breaker() *FailOpenBreaker {
	return p.breaker
}

// Controller returns the underlying PID concurrency controller.
func (p *Proxy) Controller() *controller.ConcurrencyController {
	return p.ctrl
}

// ServeHTTP handles incoming proxy requests, /metrics, and /healthz.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/metrics":
		p.serveMetrics(w)
		return
	case "/healthz":
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
		return
	}

	start := time.Now()
	p.reg.IncTotal()

	tenantID := r.Header.Get(HeaderTenantID)
	if tenantID == "" {
		tenantID = "anonymous"
	}
	origTier := queue.ParseTier(r.Header.Get(HeaderPriorityTier))

	// Fail-open guard: bypass admission control if internal breaker is open.
	if p.breaker.ShouldBypass(start) {
		p.reg.IncFailOpen()
		w.Header().Set(HeaderDecision, "fail-open")
		p.forwardUpstream(w, r, origTier, start, false, -1, "")
		return
	}

	decision, err := p.safeAdmit(r.Context(), tenantID, origTier, start)
	if err != nil {
		// Internal admission panic or fault -> trip breaker and fail open.
		p.breaker.RecordInternalError(time.Now())
		p.reg.IncFailOpen()
		w.Header().Set(HeaderDecision, "fail-open")
		w.Header().Set(HeaderReason, "internal_error")
		p.forwardUpstream(w, r, origTier, start, false, -1, "")
		return
	}
	p.breaker.RecordSuccess()

	w.Header().Set(HeaderLimit, strconv.Itoa(p.ctrl.Limit()))
	w.Header().Set(HeaderEffectiveTier, decision.effectiveTier.String())

	if !decision.admitted {
		if p.cfg.ShadowMode {
			p.reg.IncShadowShed()
			if p.logger != nil {
				p.logger.Printf("shadow_shed tenant=%s tier=%s effective=%s reason=%s limit=%d inflight=%d",
					tenantID, origTier, decision.effectiveTier, decision.reason, p.ctrl.Limit(), p.ctrl.InFlight())
			}
			w.Header().Set(HeaderDecision, "shadow-shed")
			w.Header().Set(HeaderReason, string(decision.reason))
			p.ctrl.ForceAcquire()
			p.tenants.MarkAdmitted(tenantID, time.Now())
			p.forwardUpstream(w, r, origTier, start, true, -1, tenantID)
			return
		}

		p.reg.RecordShed(origTier, decision.reason)
		w.Header().Set(HeaderDecision, "shed")
		w.Header().Set(HeaderReason, string(decision.reason))
		w.Header().Set("Retry-After", "1")
		if decision.reason == metrics.ReasonNoisyNeighbor {
			http.Error(w, "too many requests: tenant exceeded fair share during contention", http.StatusTooManyRequests)
		} else {
			http.Error(w, fmt.Sprintf("service overloaded: %s", decision.reason), http.StatusServiceUnavailable)
		}
		return
	}

	p.reg.RecordAdmit(origTier)
	w.Header().Set(HeaderDecision, "admit")
	if decision.shardID >= 0 {
		w.Header().Set(HeaderShard, strconv.Itoa(decision.shardID))
	}
	p.tenants.MarkAdmitted(tenantID, time.Now())
	p.forwardUpstream(w, r, origTier, start, true, decision.shardID, tenantID)
}

type admissionResult struct {
	admitted      bool
	reason        metrics.ShedReason
	shardID       int
	effectiveTier queue.Tier
}

func (p *Proxy) safeAdmit(ctx context.Context, tenantID string, origTier queue.Tier, now time.Time) (res admissionResult, retErr error) {
	defer func() {
		if rec := recover(); rec != nil {
			retErr = fmt.Errorf("admission panic: %v", rec)
		}
	}()

	if p.cfg.InjectPanicHook != nil {
		p.cfg.InjectPanicHook()
	}

	limit := p.ctrl.Limit()
	underContention := p.ctrl.Utilization() >= 0.65 || p.ctrl.IsOverloaded() || p.pq.Depth() > 0

	assess := p.tenants.ObserveAndAssess(tenantID, now, limit, underContention)
	effTier := origTier

	// 1. Multi-tenant fairness gate: shed excess noisy-neighbor traffic under contention.
	if assess.ExceedsFairQuota {
		return admissionResult{
			admitted:      false,
			reason:        metrics.ReasonNoisyNeighbor,
			shardID:       -1,
			effectiveTier: queue.Tier5,
		}, nil
	}
	if assess.IsNoisy && underContention {
		effTier = queue.Tier5
	}

	// 2. Virtual shuffle sharding gate: isolate tenant to its k of N virtual pools.
	shardID, shardOK := p.sharder.TryAcquire(tenantID, limit)
	if !shardOK {
		// Noisy neighbors or low-priority batch traffic hitting their shard ceiling
		// are shed immediately so they cannot spill into shared queues.
		if assess.IsNoisy || effTier >= queue.Tier4 {
			return admissionResult{
				admitted:      false,
				reason:        metrics.ReasonShardSaturated,
				shardID:       -1,
				effectiveTier: effTier,
			}, nil
		}
	}

	// 3. Global PID concurrency gate (fast path when both shard and global slot are available).
	if shardOK && p.ctrl.TryAcquire() {
		return admissionResult{
			admitted:      true,
			shardID:       shardID,
			effectiveTier: effTier,
		}, nil
	}

	// If noisy neighbor hits global limit, shed immediately rather than queueing.
	if assess.IsNoisy {
		p.sharder.Release(shardID)
		return admissionResult{
			admitted:      false,
			reason:        metrics.ReasonNoisyNeighbor,
			shardID:       -1,
			effectiveTier: effTier,
		}, nil
	}

	// 4. Priority-aware CoDel queue wait.
	// Release shard while waiting so queued requests do not pin shard capacity.
	if shardOK {
		p.sharder.Release(shardID)
	}

	if err := p.pq.Wait(ctx, effTier); err != nil {
		reason := metrics.ReasonCoDelSojourn
		if errors.Is(err, queue.ErrQueueFull) {
			reason = metrics.ReasonQueueFull
		} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			reason = metrics.ReasonPIDLimit
		}
		return admissionResult{
			admitted:      false,
			reason:        reason,
			shardID:       -1,
			effectiveTier: effTier,
		}, nil
	}

	// Woken by DispatchNext: claim a global slot and shard slot.
	// Re-acquire global slot; if limit contracted while waking, shed lower priorities.
	if !p.ctrl.TryAcquire() {
		if effTier <= queue.Tier1 {
			// Give critical t0/t1 requests one brief retry slot above soft ceiling.
			p.ctrl.ForceAcquire()
		} else {
			return admissionResult{
				admitted:      false,
				reason:        metrics.ReasonPIDLimit,
				shardID:       -1,
				effectiveTier: effTier,
			}, nil
		}
	}

	shardID, shardOK = p.sharder.TryAcquire(tenantID, p.ctrl.Limit())
	if !shardOK {
		if !assess.IsNoisy && effTier <= queue.Tier2 {
			// Compliant interactive traffic woken from queue proceeds on fallback shard -1.
			shardID = -1
		} else {
			p.ctrl.CancelAcquire()
			return admissionResult{
				admitted:      false,
				reason:        metrics.ReasonShardSaturated,
				shardID:       -1,
				effectiveTier: effTier,
			}, nil
		}
	}

	return admissionResult{
		admitted:      true,
		shardID:       shardID,
		effectiveTier: effTier,
	}, nil
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func (p *Proxy) forwardUpstream(
	w http.ResponseWriter,
	r *http.Request,
	origTier queue.Tier,
	start time.Time,
	countedInFlight bool,
	shardID int,
	tenantID string,
) {
	rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
	p.rp.ServeHTTP(rec, r)

	rtt := time.Since(start)
	serverErr := rec.status >= 500
	if serverErr {
		p.reg.IncUpstreamError()
	}
	p.reg.ObserveLatency(origTier, rtt)

	if shardID >= 0 {
		p.sharder.Release(shardID)
	}
	if tenantID != "" {
		p.tenants.MarkCompleted(tenantID)
	}
	if countedInFlight {
		p.ctrl.Release(rtt, serverErr)
		now := time.Now()
		// Wake highest-priority queued request if capacity is available.
		if p.ctrl.InFlight() < int64(p.ctrl.Limit()) {
			p.pq.DispatchNext(now)
		} else if p.ctrl.IsOverloaded() && p.pq.Depth() > 0 {
			// Under active overload, shed lowest-priority queued items proactively.
			p.pq.ShedLowestPriority(2, queue.Tier2)
		}
	}
}

func (p *Proxy) serveMetrics(w http.ResponseWriter) {
	snap := p.MetricsSnapshot()
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(snap)
}
