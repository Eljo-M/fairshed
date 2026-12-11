package tenant

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestTrackerIdentifiesNoisyNeighbor(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Window = 1 * time.Second
	cfg.NoisyMultiplier = 2.2
	cfg.MinNoisyRPS = 10.0
	tr := NewTracker(cfg)

	now := time.Now()
	// 10 healthy tenants sending 10 req/s each.
	for i := 0; i < 10; i++ {
		tid := fmt.Sprintf("good-%d", i)
		for r := 0; r < 10; r++ {
			a := tr.ObserveAndAssess(tid, now, 20, true)
			if a.IsNoisy {
				t.Fatalf("healthy tenant %s falsely flagged noisy: %+v", tid, a)
			}
		}
	}

	// 1 abusive tenant sending 80 req/s (8x fair share).
	var last Assessment
	for r := 0; r < 80; r++ {
		last = tr.ObserveAndAssess("abuser", now, 20, true)
		if !last.ExceedsFairQuota {
			tr.MarkAdmitted("abuser", now)
		}
	}
	if !last.IsNoisy {
		t.Fatalf("expected abuser to be flagged noisy, got %+v", last)
	}
	if !last.ExceedsFairQuota {
		t.Fatalf("expected abuser to exceed fair quota under contention, got %+v", last)
	}
}

func TestTrackerFairShareResistantToSingleAbuser(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Window = 1 * time.Second
	tr := NewTracker(cfg)

	now := time.Now()
	for i := 0; i < 5; i++ {
		for r := 0; r < 10; r++ {
			tr.ObserveAndAssess(fmt.Sprintf("t-%d", i), now, 20, false)
		}
	}
	// Single abuser blasts 500 req/s; median fair share must remain anchored at 10 req/s.
	for r := 0; r < 500; r++ {
		tr.ObserveAndAssess("whale", now, 20, false)
	}

	snap := tr.Snapshot(now)
	if snap.FairShareRPS < 9.0 || snap.FairShareRPS > 11.0 {
		t.Fatalf("median fair share was skewed by single abuser: got %.2f, want ~10.0", snap.FairShareRPS)
	}
	if len(snap.NoisyTenants) != 1 || snap.NoisyTenants[0] != "whale" {
		t.Fatalf("expected only [whale] in NoisyTenants, got %v", snap.NoisyTenants)
	}
}

func TestTrackerSlidingWindowDecay(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Window = 500 * time.Millisecond
	cfg.NumBuckets = 5
	tr := NewTracker(cfg)

	t0 := time.Now()
	for i := 0; i < 30; i++ {
		tr.ObserveAndAssess("bursty", t0, 10, false)
	}
	if snap := tr.Snapshot(t0); snap.TotalRPS == 0 {
		t.Fatalf("expected non-zero RPS immediately after burst")
	}

	// After full window elapses with no traffic, burst must decay to 0.
	t1 := t0.Add(600 * time.Millisecond)
	if snap := tr.Snapshot(t1); snap.TotalRPS != 0 {
		t.Fatalf("expected 0 RPS after window elapsed, got %.2f", snap.TotalRPS)
	}
}

func TestTrackerConcurrentAccessRace(t *testing.T) {
	tr := NewTracker(DefaultConfig())
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		tid := fmt.Sprintf("tenant-%d", g%5)
		go func(id string) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				now := time.Now()
				_ = tr.ObserveAndAssess(id, now, 16, i%2 == 0)
				tr.MarkAdmitted(id, now)
				tr.MarkCompleted(id)
				if i%40 == 0 {
					_ = tr.Snapshot(now)
				}
			}
		}(tid)
	}
	wg.Wait()
}
