package controller

import (
	"math"
	"sync"
	"testing"
	"time"
)

func TestHiccupSamplerMeasuresAndDecays(t *testing.T) {
	cfg := DefaultHiccupConfig()
	cfg.Interval = 2 * time.Millisecond
	cfg.Threshold = 4 * time.Millisecond
	cfg.Critical = 20 * time.Millisecond
	s := NewHiccupSampler(cfg)
	defer s.Stop()

	// Wait briefly for real background ticks to verify sampler runs cleanly.
	time.Sleep(10 * time.Millisecond)
	snap := s.Snapshot()
	if snap.Samples == 0 {
		t.Fatalf("expected background hiccup sampler to collect >0 samples")
	}

	// Inject severe GC-like hiccups and verify pressure rises.
	for i := 0; i < 15; i++ {
		s.Record(25 * time.Millisecond)
	}
	highPressure := s.Pressure()
	if highPressure < 0.75 {
		t.Fatalf("expected high hiccup pressure >= 0.75 after 25ms stalls, got %.3f", highPressure)
	}

	// Inject clean 0ms ticks and verify pressure decays back toward zero.
	for i := 0; i < 120; i++ {
		s.Record(0)
	}
	lowPressure := s.Pressure()
	if lowPressure >= 0.15 {
		t.Fatalf("expected hiccup pressure to decay below 0.15 after clean ticks, got %.3f", lowPressure)
	}
}

func TestPIDStabilityNoOscillation(t *testing.T) {
	hic := NewHiccupSampler(DefaultHiccupConfig())
	defer hic.Stop()

	cfg := DefaultPIDConfig()
	cfg.MinLimit = 4
	cfg.MaxLimit = 100
	cfg.InitialLimit = 20
	cfg.WindowInterval = 50 * time.Millisecond
	ctrl := NewConcurrencyController(cfg, hic)

	now := time.Now()
	limits := make([]int, 0, 40)

	// Feed steady 10ms RTT samples at ~200 req/s (10 samples per 50ms window).
	for w := 0; w < 40; w++ {
		for i := 0; i < 10; i++ {
			ctrl.RecordSample(10*time.Millisecond, false, now)
		}
		now = now.Add(50 * time.Millisecond)
		lim := ctrl.StepWindow(now)
		limits = append(limits, lim)
	}

	// Check last 20 windows for non-oscillating stability (low step-to-step variance).
	tail := limits[20:]
	var sum, reversals float64
	for i, v := range tail {
		sum += float64(v)
		if i >= 2 {
			d1 := tail[i-1] - tail[i-2]
			d2 := tail[i] - tail[i-1]
			if (d1 > 0 && d2 < 0) || (d1 < 0 && d2 > 0) {
				reversals++
			}
		}
	}
	mean := sum / float64(len(tail))
	var sqDiff float64
	for _, v := range tail {
		d := float64(v) - mean
		sqDiff += d * d
	}
	stddev := math.Sqrt(sqDiff / float64(len(tail)))
	if stddev > mean*0.15 {
		t.Fatalf("PID limit oscillated excessively in steady state: mean=%.2f stddev=%.2f limits=%v", mean, stddev, tail)
	}
	if reversals > 4 {
		t.Fatalf("PID limit hunted/reversed direction too often (%0.f reversals): %v", reversals, tail)
	}
}

func TestPIDContractsOnLatencySpikeAndRecovers(t *testing.T) {
	hic := NewHiccupSampler(DefaultHiccupConfig())
	defer hic.Stop()

	cfg := DefaultPIDConfig()
	cfg.MinLimit = 4
	cfg.MaxLimit = 64
	cfg.InitialLimit = 32
	cfg.WindowInterval = 50 * time.Millisecond
	ctrl := NewConcurrencyController(cfg, hic)

	now := time.Now()
	// Establish healthy 5ms baseline.
	for w := 0; w < 10; w++ {
		for i := 0; i < 15; i++ {
			ctrl.RecordSample(5*time.Millisecond, false, now)
		}
		now = now.Add(50 * time.Millisecond)
		ctrl.StepWindow(now)
	}
	baselineLimit := ctrl.Limit()

	// Inject 5x latency spike (25ms).
	for w := 0; w < 15; w++ {
		for i := 0; i < 15; i++ {
			ctrl.RecordSample(25*time.Millisecond, false, now)
		}
		now = now.Add(50 * time.Millisecond)
		ctrl.StepWindow(now)
	}
	congestedLimit := ctrl.Limit()
	if congestedLimit >= baselineLimit {
		t.Fatalf("expected PID limit to contract on 5x latency spike: baseline=%d congested=%d", baselineLimit, congestedLimit)
	}
	if !ctrl.IsOverloaded() {
		t.Fatalf("expected controller to report overload during 5x latency spike")
	}

	// Return to healthy 5ms latency with active concurrency; limit should recover.
	for i := 0; i < congestedLimit; i++ {
		ctrl.ForceAcquire()
	}
	for w := 0; w < 25; w++ {
		for i := 0; i < 20; i++ {
			ctrl.RecordSample(5*time.Millisecond, false, now)
		}
		now = now.Add(50 * time.Millisecond)
		ctrl.StepWindow(now)
	}
	for i := 0; i < congestedLimit; i++ {
		ctrl.CancelAcquire()
	}
	recoveredLimit := ctrl.Limit()
	if recoveredLimit <= congestedLimit {
		t.Fatalf("expected PID limit to recover after latency normalized: congested=%d recovered=%d", congestedLimit, recoveredLimit)
	}
}

func TestPIDReactsToRuntimeHiccupPressure(t *testing.T) {
	hic := NewHiccupSampler(DefaultHiccupConfig())
	defer hic.Stop()

	cfg := DefaultPIDConfig()
	cfg.MinLimit = 4
	cfg.MaxLimit = 64
	cfg.InitialLimit = 30
	cfg.WindowInterval = 50 * time.Millisecond
	ctrl := NewConcurrencyController(cfg, hic)

	now := time.Now()
	for w := 0; w < 5; w++ {
		for i := 0; i < 10; i++ {
			ctrl.RecordSample(5*time.Millisecond, false, now)
		}
		now = now.Add(50 * time.Millisecond)
		ctrl.StepWindow(now)
	}
	before := ctrl.Limit()

	// Inject severe runtime scheduling hiccups while keeping RTT at baseline.
	for i := 0; i < 20; i++ {
		hic.Record(30 * time.Millisecond)
	}
	for w := 0; w < 10; w++ {
		for i := 0; i < 10; i++ {
			ctrl.RecordSample(5*time.Millisecond, false, now)
		}
		now = now.Add(50 * time.Millisecond)
		ctrl.StepWindow(now)
	}
	after := ctrl.Limit()
	if after >= before {
		t.Fatalf("expected runtime hiccup pressure to reduce concurrency limit: before=%d after=%d", before, after)
	}
}

func TestPIDConcurrentAcquireReleaseRace(t *testing.T) {
	ctrl := NewConcurrencyController(DefaultPIDConfig(), nil)
	defer ctrl.Stop()

	var wg sync.WaitGroup
	for g := 0; g < 24; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				if ctrl.TryAcquire() {
					time.Sleep(100 * time.Microsecond)
					ctrl.Release(4*time.Millisecond, i%25 == 0)
				}
				_ = ctrl.Snapshot()
			}
		}()
	}
	wg.Wait()

	if got := ctrl.InFlight(); got != 0 {
		t.Fatalf("expected 0 in-flight after all workers finished, got %d", got)
	}
}
