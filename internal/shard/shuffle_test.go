package shard

import (
	"fmt"
	"math"
	"sync"
	"testing"
)

func TestShuffleShardingDeterminismAndDistinctness(t *testing.T) {
	s := NewShuffleSharder(DefaultConfig())

	first := s.Assign("tenant-alpha")
	second := s.Assign("tenant-alpha")
	if len(first) != 2 || len(second) != 2 {
		t.Fatalf("expected k=2 shards, got %v", first)
	}
	if first[0] != second[0] || first[1] != second[1] {
		t.Fatalf("Assign is not deterministic: %v vs %v", first, second)
	}
	if first[0] == first[1] {
		t.Fatalf("Assign returned duplicate shards: %v", first)
	}
}

func TestCollisionProbabilityMath(t *testing.T) {
	// N=16, k=2 -> C(16, 2) = 120 -> full collision = 1/120 = 0.008333...
	full := FullCollisionProbability(16, 2)
	wantFull := 1.0 / 120.0
	if math.Abs(full-wantFull) > 1e-9 {
		t.Fatalf("FullCollisionProbability(16,2) = %.10f, want %.10f", full, wantFull)
	}

	// Any overlap = 1 - C(14,2)/C(16,2) = 1 - 91/120 = 29/120
	overlap := AnyOverlapProbability(16, 2)
	wantOverlap := 29.0 / 120.0
	if math.Abs(overlap-wantOverlap) > 1e-9 {
		t.Fatalf("AnyOverlapProbability(16,2) = %.10f, want %.10f", overlap, wantOverlap)
	}

	// N=32, k=3 -> C(32,3) = 4960 -> full collision = 1/4960
	full32 := FullCollisionProbability(32, 3)
	if math.Abs(full32-(1.0/4960.0)) > 1e-9 {
		t.Fatalf("FullCollisionProbability(32,3) = %.10f, want %.10f", full32, 1.0/4960.0)
	}
}

func TestNoisyNeighborIsolationAcrossPools(t *testing.T) {
	s := NewShuffleSharder(Config{
		TotalShards:     16,
		ShardsPerTenant: 2,
		Seed:            "isolation-test",
	})

	globalLimit := 32
	// Abusive tenant saturates every slot it can acquire across its k=2 shards.
	abuserShards := make([]int, 0)
	for i := 0; i < 100; i++ {
		id, ok := s.TryAcquire("tenant-abusive", globalLimit)
		if !ok {
			break
		}
		abuserShards = append(abuserShards, id)
	}
	if len(abuserShards) == 0 {
		t.Fatalf("expected abuser to acquire at least 1 slot")
	}
	// Verify abuser could not exhaust more than its k=2 shards.
	if len(abuserShards) >= globalLimit/2 {
		t.Fatalf("abuser acquired too many slots (%d out of %d)", len(abuserShards), globalLimit)
	}

	// Now verify that almost all of 20 healthy tenants can still acquire slots cleanly!
	healthySucceeded := 0
	for i := 0; i < 20; i++ {
		tid := fmt.Sprintf("healthy-%02d", i)
		id, ok := s.TryAcquire(tid, globalLimit)
		if ok {
			healthySucceeded++
			s.Release(id)
		}
	}
	if healthySucceeded < 19 {
		t.Fatalf("expected >=19/20 healthy tenants isolated from saturated abuser, got %d/20", healthySucceeded)
	}

	for _, id := range abuserShards {
		s.Release(id)
	}
}

func TestShuffleSharderConcurrentAcquireReleaseRace(t *testing.T) {
	s := NewShuffleSharder(DefaultConfig())
	var wg sync.WaitGroup
	for g := 0; g < 20; g++ {
		wg.Add(1)
		tid := fmt.Sprintf("tenant-%d", g)
		go func(id string) {
			defer wg.Done()
			for i := 0; i < 250; i++ {
				if sid, ok := s.TryAcquire(id, 32); ok {
					s.Release(sid)
				}
				if i%50 == 0 {
					_ = s.Snapshot()
				}
			}
		}(tid)
	}
	wg.Wait()

	snap := s.Snapshot()
	for i, load := range snap.InFlightByShard {
		if load != 0 {
			t.Fatalf("shard %d leaked load=%d after concurrent release", i, load)
		}
	}
}
