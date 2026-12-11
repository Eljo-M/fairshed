package controller

import (
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// PIDConfig configures the Little's Law + PID adaptive concurrency controller.
type PIDConfig struct {
	// MinLimit is the floor for the dynamic in-flight concurrency ceiling.
	MinLimit int
	// MaxLimit is the hard upper bound for the concurrency ceiling.
	MaxLimit int
	// InitialLimit is the starting concurrency ceiling.
	InitialLimit int

	// WindowInterval is the cadence at which the PID loop recomputes the limit.
	WindowInterval time.Duration
	// TargetLatencyMultiplier defines targetRTT = minRTT * TargetLatencyMultiplier.
	TargetLatencyMultiplier float64
	// MinRTTFloor prevents unrealistic near-zero minRTT baselines on loopback.
	MinRTTFloor time.Duration
	// MinRTTDecayPerWindow slowly raises minRTT (e.g. 0.005 = +0.5% per window)
	// so legitimate baseline shifts are absorbed over time.
	MinRTTDecayPerWindow float64

	// PID gains operating on normalized latency error.
	Kp float64
	Ki float64
	Kd float64

	// Deadband suppresses minor limit hunting when |error| < Deadband.
	Deadband float64
	// MaxIntegral clamps the integral accumulator (anti-windup).
	MaxIntegral float64
	// MaxStepFraction caps per-window limit change to +/- MaxStepFraction of current limit.
	MaxStepFraction float64
	// HiccupWeight scales runtime hiccup pressure [0,1] into negative error.
	HiccupWeight float64
	// LittlesLawWeight blends the Little's Law estimate into the PID output [0, 0.5].
	LittlesLawWeight float64
	// RTTAlpha is the EWMA smoothing factor for short-term RTT.
	RTTAlpha float64
	// DerivativeAlpha smooths the derivative term to reject measurement noise.
	DerivativeAlpha float64
}

// DefaultPIDConfig returns tuned, non-oscillating defaults for HTTP proxies.
func DefaultPIDConfig() PIDConfig {
	return PIDConfig{
		MinLimit:                4,
		MaxLimit:                256,
		InitialLimit:            32,
		WindowInterval:          50 * time.Millisecond,
		TargetLatencyMultiplier: 1.6,
		MinRTTFloor:             2 * time.Millisecond,
		MinRTTDecayPerWindow:    0.004,
		Kp:                      0.45,
		Ki:                      0.12,
		Kd:                      0.18,
		Deadband:                0.05,
		MaxIntegral:             1.5,
		MaxStepFraction:         0.20,
		HiccupWeight:            0.85,
		LittlesLawWeight:        0.25,
		RTTAlpha:                0.25,
		DerivativeAlpha:         0.35,
	}
}

// ControllerSnapshot captures an observable state snapshot for /metrics and logs.
type ControllerSnapshot struct {
	Limit          int            `json:"limit"`
	InFlight       int64          `json:"in_flight"`
	MinRTTMs       float64        `json:"min_rtt_ms"`
	EWMARTTMs      float64        `json:"ewma_rtt_ms"`
	TargetRTTMs    float64        `json:"target_rtt_ms"`
	Gradient       float64        `json:"gradient"`
	ThroughputRPS  float64        `json:"throughput_rps"`
	LittlesEst     float64        `json:"littles_estimate"`
	LastError      float64        `json:"last_error"`
	Integral       float64        `json:"integral"`
	FilteredDeriv  float64        `json:"filtered_derivative"`
	Hiccup         HiccupSnapshot `json:"hiccup"`
	Updates        uint64         `json:"updates"`
	OverloadSignal bool           `json:"overload_signal"`
}

// ConcurrencyController combines a Little's Law concurrency estimator, smoothed
// latency gradient, PID feedback control, and runtime hiccup sampling.
type ConcurrencyController struct {
	cfg     PIDConfig
	hiccup  *HiccupSampler
	ownsHic bool

	inFlight int64
	limit    int64

	mu             sync.Mutex
	limitFloat     float64
	minRTTNs       float64
	ewmaRTTNs      float64
	windowRTTCount int64
	windowRTTSumNs float64
	windowErrors   int64
	lastWindowTime time.Time
	throughputRPS  float64
	littlesEst     float64
	integral       float64
	prevError      float64
	filteredDeriv  float64
	lastError      float64
	lastGradient   float64
	updates        uint64
	overloadSignal bool
	hasInitialized bool
}

// NewConcurrencyController constructs a PID concurrency controller.
// If hiccup is nil, an internal 2ms HiccupSampler is created and owned by the controller.
func NewConcurrencyController(cfg PIDConfig, hiccup *HiccupSampler) *ConcurrencyController {
	if cfg.MinLimit < 1 {
		cfg.MinLimit = 1
	}
	if cfg.MaxLimit < cfg.MinLimit {
		cfg.MaxLimit = cfg.MinLimit
	}
	if cfg.InitialLimit < cfg.MinLimit || cfg.InitialLimit > cfg.MaxLimit {
		cfg.InitialLimit = clampInt(cfg.InitialLimit, cfg.MinLimit, cfg.MaxLimit)
		if cfg.InitialLimit == 0 {
			cfg.InitialLimit = cfg.MinLimit
		}
	}
	if cfg.WindowInterval <= 0 {
		cfg.WindowInterval = 50 * time.Millisecond
	}
	if cfg.TargetLatencyMultiplier <= 1.0 {
		cfg.TargetLatencyMultiplier = 1.5
	}
	if cfg.MinRTTFloor <= 0 {
		cfg.MinRTTFloor = 1 * time.Millisecond
	}
	if cfg.RTTAlpha <= 0 || cfg.RTTAlpha > 1 {
		cfg.RTTAlpha = 0.25
	}
	if cfg.DerivativeAlpha <= 0 || cfg.DerivativeAlpha > 1 {
		cfg.DerivativeAlpha = 0.35
	}
	if cfg.MaxStepFraction <= 0 || cfg.MaxStepFraction > 0.5 {
		cfg.MaxStepFraction = 0.20
	}
	if cfg.MaxIntegral <= 0 {
		cfg.MaxIntegral = 1.5
	}

	ownsHic := false
	if hiccup == nil {
		hiccup = NewHiccupSampler(DefaultHiccupConfig())
		ownsHic = true
	}

	cc := &ConcurrencyController{
		cfg:            cfg,
		hiccup:         hiccup,
		ownsHic:        ownsHic,
		limit:          int64(cfg.InitialLimit),
		limitFloat:     float64(cfg.InitialLimit),
		lastWindowTime: time.Now(),
		lastGradient:   1.0,
	}
	return cc
}

// Stop releases the owned HiccupSampler if one was created internally.
func (c *ConcurrencyController) Stop() {
	if c.ownsHic && c.hiccup != nil {
		c.hiccup.Stop()
	}
}

// Limit returns the current dynamic concurrency ceiling.
func (c *ConcurrencyController) Limit() int {
	return int(atomic.LoadInt64(&c.limit))
}

// InFlight returns the current count of active in-flight requests.
func (c *ConcurrencyController) InFlight() int64 {
	return atomic.LoadInt64(&c.inFlight)
}

// Utilization returns the current in-flight / limit ratio.
func (c *ConcurrencyController) Utilization() float64 {
	lim := atomic.LoadInt64(&c.limit)
	if lim <= 0 {
		return 1.0
	}
	return float64(atomic.LoadInt64(&c.inFlight)) / float64(lim)
}

// TryAcquire attempts to claim an in-flight concurrency slot without blocking.
func (c *ConcurrencyController) TryAcquire() bool {
	for {
		cur := atomic.LoadInt64(&c.inFlight)
		lim := atomic.LoadInt64(&c.limit)
		if cur >= lim {
			return false
		}
		if atomic.CompareAndSwapInt64(&c.inFlight, cur, cur+1) {
			return true
		}
	}
}

// ForceAcquire increments in-flight regardless of limit (used in shadow/fail-open modes).
func (c *ConcurrencyController) ForceAcquire() {
	atomic.AddInt64(&c.inFlight, 1)
}

// CancelAcquire decrements in-flight without recording an RTT sample (used when
// an acquired slot is aborted before forwarding upstream).
func (c *ConcurrencyController) CancelAcquire() {
	if atomic.AddInt64(&c.inFlight, -1) < 0 {
		atomic.StoreInt64(&c.inFlight, 0)
	}
}

// Release decrements in-flight and records the completed request RTT and outcome.
func (c *ConcurrencyController) Release(rtt time.Duration, serverErr bool) {
	if atomic.AddInt64(&c.inFlight, -1) < 0 {
		atomic.StoreInt64(&c.inFlight, 0)
	}
	c.RecordSample(rtt, serverErr, time.Now())
}

// RecordSample feeds an observed request latency into the Little's Law + PID loop.
// Exported with an explicit timestamp for deterministic stability testing.
func (c *ConcurrencyController) RecordSample(rtt time.Duration, serverErr bool, now time.Time) {
	if rtt < c.cfg.MinRTTFloor {
		rtt = c.cfg.MinRTTFloor
	}
	rttNs := float64(rtt.Nanoseconds())

	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.hasInitialized {
		c.minRTTNs = rttNs
		c.ewmaRTTNs = rttNs
		c.lastWindowTime = now
		c.hasInitialized = true
	} else {
		if rttNs < c.minRTTNs {
			c.minRTTNs = rttNs
		}
		c.ewmaRTTNs = c.cfg.RTTAlpha*rttNs + (1.0-c.cfg.RTTAlpha)*c.ewmaRTTNs
	}

	c.windowRTTCount++
	c.windowRTTSumNs += rttNs
	if serverErr {
		c.windowErrors++
	}

	elapsed := now.Sub(c.lastWindowTime)
	if elapsed >= c.cfg.WindowInterval {
		c.stepLocked(now, elapsed)
	}
}

// StepWindow forces a PID evaluation step at timestamp now (useful in unit tests).
func (c *ConcurrencyController) StepWindow(now time.Time) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	elapsed := now.Sub(c.lastWindowTime)
	if elapsed <= 0 {
		elapsed = c.cfg.WindowInterval
	}
	c.stepLocked(now, elapsed)
	return int(atomic.LoadInt64(&c.limit))
}

func (c *ConcurrencyController) stepLocked(now time.Time, elapsed time.Duration) {
	dtSec := elapsed.Seconds()
	if dtSec <= 0 {
		dtSec = c.cfg.WindowInterval.Seconds()
	}

	count := c.windowRTTCount
	errs := c.windowErrors
	sumNs := c.windowRTTSumNs

	c.windowRTTCount = 0
	c.windowErrors = 0
	c.windowRTTSumNs = 0
	c.lastWindowTime = now

	if count == 0 {
		// No completions in window: only react if runtime hiccup is severe.
		hp := c.hiccup.Pressure()
		if hp > 0.5 {
			reduced := c.limitFloat * (1.0 - 0.1*hp)
			c.applyLimitLocked(reduced)
			c.overloadSignal = true
		}
		return
	}

	// Decay minRTT upward so sustained downstream brownouts do not permanently
	// pin the concurrency limit at MinLimit when actual service time shifts.
	if c.minRTTNs > 0 {
		decay := c.cfg.MinRTTDecayPerWindow
		if c.ewmaRTTNs > 2.5*c.minRTTNs {
			decay *= 3.0
		}
		c.minRTTNs *= (1.0 + decay)
		floorNs := float64(c.cfg.MinRTTFloor.Nanoseconds())
		if c.minRTTNs < floorNs {
			c.minRTTNs = floorNs
		}
	}

	windowMeanNs := sumNs / float64(count)
	if windowMeanNs < c.minRTTNs {
		c.minRTTNs = windowMeanNs
	}

	// Little's Law: L = lambda * W_target
	c.throughputRPS = float64(count) / dtSec
	targetRTTNs := c.minRTTNs * c.cfg.TargetLatencyMultiplier
	if targetRTTNs < float64(c.cfg.MinRTTFloor.Nanoseconds()) {
		targetRTTNs = float64(c.cfg.MinRTTFloor.Nanoseconds())
	}
	targetRTTSec := targetRTTNs / 1e9
	c.littlesEst = c.throughputRPS * targetRTTSec

	// Smoothed latency gradient in [0.25, 1.0].
	gradient := 1.0
	if c.ewmaRTTNs > 0 {
		gradient = targetRTTNs / c.ewmaRTTNs
	}
	if gradient > 1.0 {
		gradient = 1.0
	} else if gradient < 0.25 {
		gradient = 0.25
	}
	c.lastGradient = gradient

	// Normalized error: positive when faster than target, negative when congested.
	rawErr := (targetRTTNs - c.ewmaRTTNs) / targetRTTNs
	if rawErr > 1.0 {
		rawErr = 1.0
	} else if rawErr < -1.5 {
		rawErr = -1.5
	}

	// Fold in backend error ratio and runtime hiccup pressure.
	errRatio := float64(errs) / float64(count)
	hiccupPressure := c.hiccup.Pressure()
	errSignal := rawErr - 1.5*errRatio - c.cfg.HiccupWeight*hiccupPressure

	// Deadband prevents hunting when close to setpoint.
	effectiveErr := errSignal
	if math.Abs(effectiveErr) < c.cfg.Deadband {
		effectiveErr = 0
		// Gently bleed integral inside the deadband to settle smoothly.
		c.integral *= 0.9
	}

	// Derivative with low-pass filter to damp jitter.
	rawDeriv := (effectiveErr - c.prevError) / math.Max(dtSec, 0.01)
	// Clamp raw derivative so sudden step spikes do not invert control direction violently.
	rawDeriv = clampFloat(rawDeriv, -5.0, 5.0)
	c.filteredDeriv = c.cfg.DerivativeAlpha*rawDeriv + (1.0-c.cfg.DerivativeAlpha)*c.filteredDeriv
	c.prevError = effectiveErr
	c.lastError = errSignal

	// Anti-windup integral: only integrate if not already saturated in that direction.
	atMin := c.limitFloat <= float64(c.cfg.MinLimit)+0.01
	atMax := c.limitFloat >= float64(c.cfg.MaxLimit)-0.01
	if !(atMin && effectiveErr < 0) && !(atMax && effectiveErr > 0) {
		c.integral = clampFloat(c.integral+effectiveErr*dtSec, -c.cfg.MaxIntegral, c.cfg.MaxIntegral)
	}

	// PID fractional adjustment.
	pidOutput := c.cfg.Kp*effectiveErr + c.cfg.Ki*c.integral + c.cfg.Kd*c.filteredDeriv

	// Only allow upward growth when concurrency is actually being utilized (>50%),
	// preventing unbounded limit inflation during idle periods.
	inFlight := float64(atomic.LoadInt64(&c.inFlight))
	if pidOutput > 0 && inFlight < 0.45*c.limitFloat && c.littlesEst < 0.6*c.limitFloat {
		pidOutput *= 0.25
	}

	// Clamp single-window step size to prevent oscillation.
	stepFrac := clampFloat(pidOutput, -c.cfg.MaxStepFraction, c.cfg.MaxStepFraction)
	pidLimit := c.limitFloat * (1.0 + stepFrac)

	// Blend with Little's Law sustainable estimate (scaled by gradient and small headroom).
	nextLimit := pidLimit
	if c.littlesEst >= float64(c.cfg.MinLimit)*0.5 && c.cfg.LittlesLawWeight > 0 {
		// Add small queue exploration headroom (sqrt(L)) when healthy, contract when congested.
		headroom := math.Sqrt(math.Max(c.littlesEst, 1.0)) * gradient
		littlesTarget := c.littlesEst*gradient + headroom
		w := c.cfg.LittlesLawWeight
		blended := (1.0-w)*pidLimit + w*littlesTarget
		// Still respect the max per-window step cap for smoothness.
		maxDelta := c.limitFloat * c.cfg.MaxStepFraction
		nextLimit = clampFloat(blended, c.limitFloat-maxDelta, c.limitFloat+maxDelta)
	}

	c.overloadSignal = errSignal < -0.15 || gradient < 0.75 || hiccupPressure > 0.35
	c.applyLimitLocked(nextLimit)
	c.updates++
}

func (c *ConcurrencyController) applyLimitLocked(val float64) {
	clamped := clampFloat(val, float64(c.cfg.MinLimit), float64(c.cfg.MaxLimit))
	c.limitFloat = clamped
	rounded := int64(math.Round(clamped))
	if rounded < int64(c.cfg.MinLimit) {
		rounded = int64(c.cfg.MinLimit)
	}
	if rounded > int64(c.cfg.MaxLimit) {
		rounded = int64(c.cfg.MaxLimit)
	}
	atomic.StoreInt64(&c.limit, rounded)
}

// IsOverloaded reports whether the PID controller currently sees latency or hiccup congestion.
func (c *ConcurrencyController) IsOverloaded() bool {
	c.mu.Lock()
	v := c.overloadSignal
	c.mu.Unlock()
	return v
}

// Snapshot returns an observable copy of the controller state.
func (c *ConcurrencyController) Snapshot() ControllerSnapshot {
	c.mu.Lock()
	minRTTMs := c.minRTTNs / 1e6
	ewmaRTTMs := c.ewmaRTTNs / 1e6
	targetRTTMs := (c.minRTTNs * c.cfg.TargetLatencyMultiplier) / 1e6
	snap := ControllerSnapshot{
		Limit:          int(atomic.LoadInt64(&c.limit)),
		InFlight:       atomic.LoadInt64(&c.inFlight),
		MinRTTMs:       round3(minRTTMs),
		EWMARTTMs:      round3(ewmaRTTMs),
		TargetRTTMs:    round3(targetRTTMs),
		Gradient:       round3(c.lastGradient),
		ThroughputRPS:  round3(c.throughputRPS),
		LittlesEst:     round3(c.littlesEst),
		LastError:      round3(c.lastError),
		Integral:       round3(c.integral),
		FilteredDeriv:  round3(c.filteredDeriv),
		Hiccup:         c.hiccup.Snapshot(),
		Updates:        c.updates,
		OverloadSignal: c.overloadSignal,
	}
	c.mu.Unlock()
	return snap
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func clampFloat(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func round3(v float64) float64 {
	return math.Round(v*1000) / 1000
}
