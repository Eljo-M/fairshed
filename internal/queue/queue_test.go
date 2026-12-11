package queue

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestParseTier(t *testing.T) {
	cases := map[string]Tier{
		"t0":      Tier0,
		"T0":      Tier0,
		"0":       Tier0,
		"t1":      Tier1,
		"t2":      Tier2,
		"t3":      Tier3,
		"t4":      Tier4,
		"t5":      Tier5,
		"5":       Tier5,
		"":        Tier2,
		"invalid": Tier2,
	}
	for in, want := range cases {
		if got := ParseTier(in); got != want {
			t.Errorf("ParseTier(%q) = %v, want %v", in, got, want)
		}
	}
}

func TestCoDelSojournTimeShedding(t *testing.T) {
	c := NewCoDelState(10*time.Millisecond, 50*time.Millisecond)
	base := time.Now()

	// Below target never drops.
	if c.ShouldDrop(5*time.Millisecond, base) {
		t.Fatalf("should not drop when sojourn < target")
	}

	// Above target for less than one interval should not drop yet.
	if c.ShouldDrop(15*time.Millisecond, base.Add(10*time.Millisecond)) {
		t.Fatalf("should not drop immediately on first sojourn above target")
	}
	if c.ShouldDrop(15*time.Millisecond, base.Add(40*time.Millisecond)) {
		t.Fatalf("should not drop before full interval elapses")
	}

	// After full interval above target, CoDel enters dropping state.
	if !c.ShouldDrop(15*time.Millisecond, base.Add(65*time.Millisecond)) {
		t.Fatalf("expected CoDel to drop once sojourn exceeded target for >= interval")
	}
	if !c.Dropping() {
		t.Fatalf("expected CoDel state machine to be in dropping mode")
	}

	// Dropping exits as soon as sojourn falls below target.
	if c.ShouldDrop(4*time.Millisecond, base.Add(80*time.Millisecond)) {
		t.Fatalf("should not drop once sojourn drops below target")
	}
	if c.Dropping() {
		t.Fatalf("expected CoDel to exit dropping mode after queue drained")
	}
}

func TestPriorityDispatchOrder(t *testing.T) {
	cfg := DefaultPriorityQueueConfig()
	for i := 0; i < NumTiers; i++ {
		cfg.Targets[i] = 500 * time.Millisecond
		cfg.Intervals[i] = 1 * time.Second
	}
	pq := NewPriorityCoDelQueue(cfg)

	orderCh := make(chan Tier, 3)
	errCh := make(chan error, 3)
	var wg sync.WaitGroup

	// Enqueue t5, t2, and t0 concurrently; ensure all three are queued before dispatch.
	tiers := []Tier{Tier5, Tier2, Tier0}
	for _, tier := range tiers {
		wg.Add(1)
		go func(tr Tier) {
			defer wg.Done()
			if err := pq.Wait(context.Background(), tr); err != nil {
				errCh <- err
				return
			}
			orderCh <- tr
		}(tier)
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	for pq.Depth() < 3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if pq.Depth() != 3 {
		t.Fatalf("expected 3 queued waiters, got %d", pq.Depth())
	}

	// Dispatch one by one and wait for each goroutine to record its tier so
	// scheduling jitter cannot reorder channel writes.
	want := []Tier{Tier0, Tier2, Tier5}
	order := make([]Tier, 0, 3)
	for i := 0; i < 3; i++ {
		if !pq.DispatchNext(time.Now()) {
			pq.ShedLowestPriority(3, Tier0)
			wg.Wait()
			t.Fatalf("DispatchNext %d returned false", i)
		}
		select {
		case tr := <-orderCh:
			order = append(order, tr)
		case err := <-errCh:
			pq.ShedLowestPriority(3, Tier0)
			wg.Wait()
			t.Fatalf("unexpected error waiting on dispatch %d: %v", i, err)
		case <-time.After(500 * time.Millisecond):
			pq.ShedLowestPriority(3, Tier0)
			wg.Wait()
			t.Fatalf("timed out waiting for dispatched tier %d", i)
		}
	}
	wg.Wait()

	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("dispatch order = %v, want %v", order, want)
		}
	}
}

func TestShedLowestPriorityProtectsT0(t *testing.T) {
	pq := NewPriorityCoDelQueue(DefaultPriorityQueueConfig())

	errT0 := make(chan error, 1)
	errT5 := make(chan error, 1)

	go func() { errT0 <- pq.Wait(context.Background(), Tier0) }()
	go func() { errT5 <- pq.Wait(context.Background(), Tier5) }()

	deadline := time.Now().Add(500 * time.Millisecond)
	for pq.Depth() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	shed := pq.ShedLowestPriority(1, Tier1)
	if shed != 1 {
		t.Fatalf("expected 1 shed item, got %d", shed)
	}

	if err := <-errT5; !errors.Is(err, ErrQueueShed) {
		t.Fatalf("expected t5 to receive ErrQueueShed, got %v", err)
	}

	// t0 should still be queued and dispatch cleanly.
	if !pq.DispatchNext(time.Now()) {
		t.Fatalf("expected t0 to remain queued and dispatch")
	}
	if err := <-errT0; err != nil {
		t.Fatalf("expected t0 to be admitted, got %v", err)
	}
}

func TestMaxDepthEvictsLowerPriority(t *testing.T) {
	cfg := DefaultPriorityQueueConfig()
	cfg.MaxTotalDepth = 1
	pq := NewPriorityCoDelQueue(cfg)

	errT4 := make(chan error, 1)
	errT0 := make(chan error, 1)

	go func() { errT4 <- pq.Wait(context.Background(), Tier4) }()
	deadline := time.Now().Add(500 * time.Millisecond)
	for pq.Depth() < 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	// Incoming t0 should evict queued t4 when queue is at MaxTotalDepth.
	go func() { errT0 <- pq.Wait(context.Background(), Tier0) }()
	if err := <-errT4; !errors.Is(err, ErrQueueShed) {
		t.Fatalf("expected t4 to be evicted by incoming t0, got %v", err)
	}

	if !pq.DispatchNext(time.Now()) {
		t.Fatalf("expected t0 to dispatch")
	}
	if err := <-errT0; err != nil {
		t.Fatalf("expected t0 to succeed, got %v", err)
	}
}

func TestQueueCancellationAndConcurrencyRace(t *testing.T) {
	pq := NewPriorityCoDelQueue(DefaultPriorityQueueConfig())

	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		tier := Tier(i % NumTiers)
		go func(tr Tier) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
			defer cancel()
			_ = pq.Wait(ctx, tr)
		}(tier)
	}

	for i := 0; i < 20; i++ {
		time.Sleep(2 * time.Millisecond)
		pq.DispatchNext(time.Now())
		pq.PruneExpired(time.Now())
		_ = pq.Snapshot()
	}
	wg.Wait()

	if pq.Depth() != 0 {
		t.Fatalf("expected queue depth 0 after all waiters resolved, got %d", pq.Depth())
	}
}
