package proxy

import (
	"sync"
	"time"
)

// BreakerState represents the operational state of the fail-open guard.
type BreakerState string

const (
	BreakerClosed   BreakerState = "closed"    // Normal admission control active
	BreakerOpen     BreakerState = "open"      // Bypass admission control (fail-open)
	BreakerHalfOpen BreakerState = "half_open" // Probing recovery of admission control
)

// BreakerConfig configures the fail-open internal circuit breaker.
type BreakerConfig struct {
	// ErrorThreshold is the number of internal admission-control failures required
	// to trip into fail-open mode. Defaults to 3.
	ErrorThreshold int
	// Cooldown is how long the breaker stays open before probing recovery.
	// Defaults to 10s.
	Cooldown time.Duration
}

// DefaultBreakerConfig returns defaults for the fail-open guard.
func DefaultBreakerConfig() BreakerConfig {
	return BreakerConfig{
		ErrorThreshold: 3,
		Cooldown:       10 * time.Second,
	}
}

// BreakerSnapshot is exported in /metrics.
type BreakerSnapshot struct {
	State          BreakerState `json:"state"`
	InternalErrors int          `json:"internal_errors"`
	Trips          uint64       `json:"trips"`
}

// FailOpenBreaker protects the proxy data plane from bugs, panics, or stalls
// inside the admission-control subsystem. When tripped, requests bypass load
// shedding and forward directly to upstream instead of blackholing traffic.
type FailOpenBreaker struct {
	cfg BreakerConfig

	mu             sync.Mutex
	state          BreakerState
	internalErrors int
	openedAt       time.Time
	trips          uint64
}

// NewFailOpenBreaker initializes a closed fail-open circuit breaker.
func NewFailOpenBreaker(cfg BreakerConfig) *FailOpenBreaker {
	if cfg.ErrorThreshold <= 0 {
		cfg.ErrorThreshold = 3
	}
	if cfg.Cooldown <= 0 {
		cfg.Cooldown = 10 * time.Second
	}
	return &FailOpenBreaker{
		cfg:   cfg,
		state: BreakerClosed,
	}
}

// ShouldBypass reports true when the breaker is open and traffic must fail open.
func (b *FailOpenBreaker) ShouldBypass(now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.state == BreakerClosed {
		return false
	}
	if b.state == BreakerOpen {
		if now.Sub(b.openedAt) >= b.cfg.Cooldown {
			b.state = BreakerHalfOpen
			return false
		}
		return true
	}
	// Half-open: allow admission control to run as a probe.
	return false
}

// RecordSuccess resets internal error counts and closes a half-open breaker.
func (b *FailOpenBreaker) RecordSuccess() {
	b.mu.Lock()
	b.internalErrors = 0
	if b.state == BreakerHalfOpen {
		b.state = BreakerClosed
	}
	b.mu.Unlock()
}

// RecordInternalError records a control-plane error or recovered panic, tripping
// fail-open mode once ErrorThreshold is reached (or immediately from half-open).
func (b *FailOpenBreaker) RecordInternalError(now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.internalErrors++
	if b.state == BreakerHalfOpen || b.internalErrors >= b.cfg.ErrorThreshold {
		if b.state != BreakerOpen {
			b.trips++
		}
		b.state = BreakerOpen
		b.openedAt = now
	}
}

// ForceOpen trips the breaker immediately (e.g. emergency operator kill switch).
func (b *FailOpenBreaker) ForceOpen(now time.Time) {
	b.mu.Lock()
	if b.state != BreakerOpen {
		b.trips++
	}
	b.state = BreakerOpen
	b.openedAt = now
	b.mu.Unlock()
}

// Snapshot returns the current fail-open breaker status.
func (b *FailOpenBreaker) Snapshot() BreakerSnapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	return BreakerSnapshot{
		State:          b.state,
		InternalErrors: b.internalErrors,
		Trips:          b.trips,
	}
}
