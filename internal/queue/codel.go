package queue

import (
	"math"
	"time"
)

// CoDelState implements the Controlled Delay (CoDel) AQM algorithm for a single
// priority queue, making drop decisions from actual queue sojourn time rather
// than static queue length.
type CoDelState struct {
	target   time.Duration
	interval time.Duration

	firstAboveTime time.Time
	dropNext       time.Time
	dropCount      uint32
	dropping       bool
}

// NewCoDelState initializes a CoDel state machine with the given target sojourn
// time and sliding observation interval.
func NewCoDelState(target, interval time.Duration) *CoDelState {
	if target <= 0 {
		target = 10 * time.Millisecond
	}
	if interval <= 0 {
		interval = 100 * time.Millisecond
	}
	return &CoDelState{
		target:   target,
		interval: interval,
	}
}

// ShouldDrop evaluates a dequeued item's sojourn time at timestamp now.
// Returns true if CoDel directs dropping this item to drain standing queue delay.
func (c *CoDelState) ShouldDrop(sojourn time.Duration, now time.Time) bool {
	if sojourn < c.target {
		// Standing queue cleared; exit dropping state.
		c.firstAboveTime = time.Time{}
		c.dropping = false
		return false
	}

	if c.firstAboveTime.IsZero() {
		c.firstAboveTime = now.Add(c.interval)
		return false
	}

	if c.dropping {
		if !now.Before(c.dropNext) {
			c.dropCount++
			c.dropNext = c.controlLaw(c.dropNext)
			return true
		}
		return false
	}

	// Enter dropping state once sojourn stays above target for at least one interval.
	if !now.Before(c.firstAboveTime) {
		c.dropping = true
		if c.dropCount > 2 && now.Sub(c.dropNext) < 8*c.interval {
			c.dropCount -= 2
		} else {
			c.dropCount = 1
		}
		c.dropNext = c.controlLaw(now)
		return true
	}

	return false
}

// ExceedsHardSojourn returns true when an item has already waited far beyond the
// CoDel target (e.g. during a sudden burst before an interval has elapsed).
func (c *CoDelState) ExceedsHardSojourn(sojourn time.Duration) bool {
	hardCap := c.target * 4
	if hardCap < 15*time.Millisecond {
		hardCap = 15 * time.Millisecond
	}
	return sojourn > hardCap
}

func (c *CoDelState) controlLaw(t time.Time) time.Time {
	count := c.dropCount
	if count < 1 {
		count = 1
	}
	step := time.Duration(float64(c.interval) / math.Sqrt(float64(count)))
	if step < time.Millisecond {
		step = time.Millisecond
	}
	return t.Add(step)
}

// Dropping reports whether the CoDel state machine is currently in dropping mode.
func (c *CoDelState) Dropping() bool {
	return c.dropping
}

// Target returns the configured CoDel sojourn target.
func (c *CoDelState) Target() time.Duration {
	return c.target
}
