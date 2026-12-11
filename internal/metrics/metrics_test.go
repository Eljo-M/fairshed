package metrics

import (
	"sync"
	"testing"
	"time"

	"github.com/Eljo-M/fairshed/internal/queue"
)

func TestHistogramPercentiles(t *testing.T) {
	h := NewHistogram()
	for i := 1; i <= 100; i++ {
		h.Observe(time.Duration(i) * time.Millisecond)
	}
	sum := h.Summary()
	if sum.Count != 100 {
		t.Fatalf("count = %d, want 100", sum.Count)
	}
	if sum.P50Ms < 40 || sum.P50Ms > 60 {
		t.Fatalf("p50 = %.2fms, expected ~50ms", sum.P50Ms)
	}
	if sum.P99Ms < 90 || sum.P99Ms > 105 {
		t.Fatalf("p99 = %.2fms, expected ~99ms", sum.P99Ms)
	}
}

func TestRegistryCountersAndSnapshotRace(t *testing.T) {
	reg := NewRegistry()
	var wg sync.WaitGroup
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			tier := queue.Tier(id % queue.NumTiers)
			for i := 0; i < 100; i++ {
				reg.IncTotal()
				if i%3 == 0 {
					reg.RecordShed(tier, ReasonNoisyNeighbor)
				} else {
					reg.RecordAdmit(tier)
					reg.ObserveLatency(tier, 5*time.Millisecond)
				}
				if i%25 == 0 {
					_ = reg.Snapshot()
				}
			}
		}(g)
	}
	wg.Wait()

	snap := reg.Snapshot()
	if snap.TotalRequests != 1200 {
		t.Fatalf("total_requests = %d, want 1200", snap.TotalRequests)
	}
	if snap.Admitted+snap.ShedTotal != 1200 {
		t.Fatalf("admitted (%d) + shed (%d) != 1200", snap.Admitted, snap.ShedTotal)
	}
}
