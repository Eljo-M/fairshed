package queue

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"
)

// Tier represents request criticality from t0 (highest/critical) to t5 (lowest/batch).
type Tier int

const (
	Tier0    Tier = 0 // Critical: checkout, auth, payments, health-critical RPCs
	Tier1    Tier = 1 // High: primary interactive user reads/writes
	Tier2    Tier = 2 // Standard: default interactive traffic
	Tier3    Tier = 3 // Normal-low: secondary feeds, recommendations
	Tier4    Tier = 4 // Low: analytics ingestion, non-urgent sync
	Tier5    Tier = 5 // Batch / best-effort: background crawls, exports, noisy-neighbor demoted
	NumTiers      = 6
)

var (
	// ErrQueueShed indicates the request was shed by CoDel sojourn control or priority eviction.
	ErrQueueShed = errors.New("fairshed: request shed by priority codel queue")
	// ErrQueueFull indicates the queue reached capacity and could not evict a lower-priority item.
	ErrQueueFull = errors.New("fairshed: priority queue full")
)

// String returns the canonical header value ("t0".."t5").
func (t Tier) String() string {
	switch t {
	case Tier0:
		return "t0"
	case Tier1:
		return "t1"
	case Tier2:
		return "t2"
	case Tier3:
		return "t3"
	case Tier4:
		return "t4"
	case Tier5:
		return "t5"
	default:
		return "t2"
	}
}

// ParseTier parses an X-Priority-Tier header ("t0"-"t5" or "0"-"5").
// Unrecognized or empty values default to Tier2.
func ParseTier(raw string) Tier {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.TrimPrefix(s, "t")
	switch s {
	case "0":
		return Tier0
	case "1":
		return Tier1
	case "2":
		return Tier2
	case "3":
		return Tier3
	case "4":
		return Tier4
	case "5":
		return Tier5
	default:
		return Tier2
	}
}

// PriorityQueueConfig configures the multi-tier CoDel queue bank.
type PriorityQueueConfig struct {
	// MaxTotalDepth is the maximum queued requests across all 6 tiers.
	MaxTotalDepth int
	// Targets specifies per-tier CoDel sojourn targets (index 0 = t0 .. 5 = t5).
	Targets [NumTiers]time.Duration
	// Intervals specifies per-tier CoDel observation windows.
	Intervals [NumTiers]time.Duration
}

// DefaultPriorityQueueConfig returns tiered CoDel defaults where lower-priority
// tiers shed much earlier than t0/t1 critical traffic.
func DefaultPriorityQueueConfig() PriorityQueueConfig {
	return PriorityQueueConfig{
		MaxTotalDepth: 256,
		Targets: [NumTiers]time.Duration{
			Tier0: 25 * time.Millisecond,
			Tier1: 18 * time.Millisecond,
			Tier2: 12 * time.Millisecond,
			Tier3: 8 * time.Millisecond,
			Tier4: 5 * time.Millisecond,
			Tier5: 3 * time.Millisecond,
		},
		Intervals: [NumTiers]time.Duration{
			Tier0: 100 * time.Millisecond,
			Tier1: 80 * time.Millisecond,
			Tier2: 60 * time.Millisecond,
			Tier3: 50 * time.Millisecond,
			Tier4: 40 * time.Millisecond,
			Tier5: 30 * time.Millisecond,
		},
	}
}

type waiter struct {
	tier       Tier
	enqueuedAt time.Time
	done       chan error // buffered size 1: nil = admitted, err = shed
	resolved   bool
}

// QueueSnapshot summarizes current queue depths and cumulative CoDel drops.
type QueueSnapshot struct {
	TotalDepth int              `json:"total_depth"`
	Depths     [NumTiers]int    `json:"depths_by_tier"`
	ShedCoDel  [NumTiers]uint64 `json:"shed_codel_by_tier"`
	ShedEvict  [NumTiers]uint64 `json:"shed_evict_by_tier"`
	Dropping   [NumTiers]bool   `json:"codel_dropping_by_tier"`
}

// PriorityCoDelQueue manages 6 priority-ordered CoDel queues.
// Higher-priority requests are always dispatched first; under overload, the
// lowest-priority tiers (t5 down to t0) are shed first based on sojourn time.
type PriorityCoDelQueue struct {
	cfg PriorityQueueConfig

	mu         sync.Mutex
	queues     [NumTiers][]*waiter
	codels     [NumTiers]*CoDelState
	totalDepth int
	shedCoDel  [NumTiers]uint64
	shedEvict  [NumTiers]uint64
}

// NewPriorityCoDelQueue creates a 6-tier priority-aware CoDel queue bank.
func NewPriorityCoDelQueue(cfg PriorityQueueConfig) *PriorityCoDelQueue {
	defaults := DefaultPriorityQueueConfig()
	if cfg.MaxTotalDepth <= 0 {
		cfg.MaxTotalDepth = defaults.MaxTotalDepth
	}
	pq := &PriorityCoDelQueue{cfg: cfg}
	for i := 0; i < NumTiers; i++ {
		t := cfg.Targets[i]
		if t <= 0 {
			t = defaults.Targets[i]
		}
		iv := cfg.Intervals[i]
		if iv <= 0 {
			iv = defaults.Intervals[i]
		}
		pq.codels[i] = NewCoDelState(t, iv)
	}
	return pq
}

// Wait enqueues a request at the given priority tier and blocks until either:
//   - DispatchNext() grants it a worker slot (returns nil),
//   - CoDel or lowest-priority eviction sheds it (returns ErrQueueShed/ErrQueueFull), or
//   - ctx is canceled (returns ctx.Err()).
func (pq *PriorityCoDelQueue) Wait(ctx context.Context, tier Tier) error {
	if tier < Tier0 || tier >= NumTiers {
		tier = Tier2
	}

	w := &waiter{
		tier:       tier,
		enqueuedAt: time.Now(),
		done:       make(chan error, 1),
	}

	pq.mu.Lock()
	if pq.totalDepth >= pq.cfg.MaxTotalDepth {
		// Try to evict one request from the lowest priority tier strictly below ours.
		if !pq.evictLowestBelowLocked(tier) {
			pq.shedEvict[tier]++
			pq.mu.Unlock()
			return ErrQueueFull
		}
	}
	pq.queues[tier] = append(pq.queues[tier], w)
	pq.totalDepth++
	pq.mu.Unlock()

	select {
	case err := <-w.done:
		return err
	case <-ctx.Done():
		pq.removeWaiter(w)
		// Drain if resolved concurrently before removal.
		select {
		case err := <-w.done:
			if err == nil {
				// Granted right as ctx canceled; caller should check ctx.Err()
				// or treat as canceled. Signal caller with ctx.Err().
				return ctx.Err()
			}
			return err
		default:
			return ctx.Err()
		}
	}
}

// DispatchNext wakes the highest-priority eligible queued waiter, applying CoDel
// sojourn-time shedding to stale items first. Returns true if a waiter was admitted.
func (pq *PriorityCoDelQueue) DispatchNext(now time.Time) bool {
	pq.mu.Lock()
	defer pq.mu.Unlock()

	for tier := Tier0; tier < NumTiers; tier++ {
		for len(pq.queues[tier]) > 0 {
			w := pq.queues[tier][0]
			pq.queues[tier][0] = nil
			pq.queues[tier] = pq.queues[tier][1:]
			pq.totalDepth--

			if w.resolved {
				continue
			}

			sojourn := now.Sub(w.enqueuedAt)
			codel := pq.codels[tier]
			if codel.ShouldDrop(sojourn, now) || codel.ExceedsHardSojourn(sojourn) {
				w.resolved = true
				pq.shedCoDel[tier]++
				w.done <- ErrQueueShed
				continue
			}

			w.resolved = true
			w.done <- nil
			return true
		}
	}
	return false
}

// ShedLowestPriority proactively evicts up to count queued items starting from
// t5 down to minTier (inclusive), protecting higher-priority tiers.
func (pq *PriorityCoDelQueue) ShedLowestPriority(count int, minTier Tier) int {
	if count <= 0 {
		return 0
	}
	if minTier < Tier0 {
		minTier = Tier0
	}

	pq.mu.Lock()
	defer pq.mu.Unlock()

	shed := 0
	for tier := Tier5; tier >= minTier && shed < count; tier-- {
		for len(pq.queues[tier]) > 0 && shed < count {
			// Evict from tail (LIFO drop for newest excess) or head; head drops oldest stale item.
			w := pq.queues[tier][0]
			pq.queues[tier][0] = nil
			pq.queues[tier] = pq.queues[tier][1:]
			pq.totalDepth--
			if w.resolved {
				continue
			}
			w.resolved = true
			pq.shedEvict[tier]++
			w.done <- ErrQueueShed
			shed++
		}
	}
	return shed
}

// PruneExpired sweeps all tiers and drops waiters whose sojourn already exceeds
// their tier's hard sojourn limit. Returns number of items pruned.
func (pq *PriorityCoDelQueue) PruneExpired(now time.Time) int {
	pq.mu.Lock()
	defer pq.mu.Unlock()

	pruned := 0
	for tier := Tier5; tier >= Tier0; tier-- {
		q := pq.queues[tier]
		kept := q[:0]
		codel := pq.codels[tier]
		for _, w := range q {
			if w.resolved {
				continue
			}
			sojourn := now.Sub(w.enqueuedAt)
			if codel.ExceedsHardSojourn(sojourn) {
				w.resolved = true
				pq.totalDepth--
				pq.shedCoDel[tier]++
				w.done <- ErrQueueShed
				pruned++
				continue
			}
			kept = append(kept, w)
		}
		for i := len(kept); i < len(q); i++ {
			q[i] = nil
		}
		pq.queues[tier] = kept
	}
	return pruned
}

func (pq *PriorityCoDelQueue) evictLowestBelowLocked(incoming Tier) bool {
	for tier := Tier5; tier > incoming; tier-- {
		for len(pq.queues[tier]) > 0 {
			w := pq.queues[tier][0]
			pq.queues[tier][0] = nil
			pq.queues[tier] = pq.queues[tier][1:]
			pq.totalDepth--
			if w.resolved {
				continue
			}
			w.resolved = true
			pq.shedEvict[tier]++
			w.done <- ErrQueueShed
			return true
		}
	}
	return false
}

func (pq *PriorityCoDelQueue) removeWaiter(target *waiter) {
	pq.mu.Lock()
	defer pq.mu.Unlock()
	if target.resolved {
		return
	}
	target.resolved = true
	q := pq.queues[target.tier]
	for i, w := range q {
		if w == target {
			copy(q[i:], q[i+1:])
			q[len(q)-1] = nil
			pq.queues[target.tier] = q[:len(q)-1]
			pq.totalDepth--
			return
		}
	}
}

// Depth returns the current total number of queued requests across all tiers.
func (pq *PriorityCoDelQueue) Depth() int {
	pq.mu.Lock()
	d := pq.totalDepth
	pq.mu.Unlock()
	return d
}

// Snapshot returns a thread-safe copy of queue depths and shedding counters.
func (pq *PriorityCoDelQueue) Snapshot() QueueSnapshot {
	pq.mu.Lock()
	defer pq.mu.Unlock()
	snap := QueueSnapshot{
		TotalDepth: pq.totalDepth,
		ShedCoDel:  pq.shedCoDel,
		ShedEvict:  pq.shedEvict,
	}
	for i := 0; i < NumTiers; i++ {
		snap.Depths[i] = len(pq.queues[i])
		snap.Dropping[i] = pq.codels[i].Dropping()
	}
	return snap
}
