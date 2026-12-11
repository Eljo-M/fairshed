package controller

import (
	"sync"
	"time"
)

// HiccupConfig configures the background runtime scheduling jitter sampler.
type HiccupConfig struct {
	// Interval is the target wakeup period for the sampler loop. Defaults to 2ms.
	Interval time.Duration
	// Threshold is the hiccup duration above which pressure starts accumulating.
	// Defaults to 4ms.
	Threshold time.Duration
	// Critical is the hiccup duration representing full saturation (pressure = 1.0).
	// Defaults to 20ms.
	Critical time.Duration
	// Alpha is the EWMA smoothing factor in (0, 1]. Defaults to 0.2.
	Alpha float64
	// PeakDecay is the exponential decay applied to the rolling peak per tick.
	// Defaults to 0.98.
	PeakDecay float64
}

// DefaultHiccupConfig returns production defaults for the 2ms hiccup sampler.
func DefaultHiccupConfig() HiccupConfig {
	return HiccupConfig{
		Interval:  2 * time.Millisecond,
		Threshold: 4 * time.Millisecond,
		Critical:  20 * time.Millisecond,
		Alpha:     0.2,
		PeakDecay: 0.98,
	}
}

// HiccupSnapshot captures an instantaneous view of runtime scheduling jitter.
type HiccupSnapshot struct {
	EWMA     time.Duration `json:"ewma_ns"`
	Peak     time.Duration `json:"peak_ns"`
	Last     time.Duration `json:"last_ns"`
	Pressure float64       `json:"pressure"`
	Samples  uint64        `json:"samples"`
}

// HiccupSampler periodically measures Go scheduler / GC / OS wakeup jitter.
// It wakes every 2ms and records how far actual wakeup drifted past the target
// interval, giving the admission controller an early CPU/GC saturation signal.
type HiccupSampler struct {
	cfg HiccupConfig

	mu      sync.RWMutex
	ewma    float64
	peak    float64
	last    time.Duration
	samples uint64

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewHiccupSampler creates and starts a background runtime hiccup sampler.
func NewHiccupSampler(cfg HiccupConfig) *HiccupSampler {
	if cfg.Interval <= 0 {
		cfg.Interval = 2 * time.Millisecond
	}
	if cfg.Threshold <= 0 {
		cfg.Threshold = 4 * time.Millisecond
	}
	if cfg.Critical <= cfg.Threshold {
		cfg.Critical = cfg.Threshold * 5
	}
	if cfg.Alpha <= 0 || cfg.Alpha > 1 {
		cfg.Alpha = 0.2
	}
	if cfg.PeakDecay <= 0 || cfg.PeakDecay >= 1 {
		cfg.PeakDecay = 0.98
	}

	s := &HiccupSampler{
		cfg:    cfg,
		stopCh: make(chan struct{}),
	}
	s.wg.Add(1)
	go s.run()
	return s
}

func (s *HiccupSampler) run() {
	defer s.wg.Done()
	timer := time.NewTimer(s.cfg.Interval)
	defer timer.Stop()

	expected := time.Now().Add(s.cfg.Interval)
	for {
		select {
		case <-s.stopCh:
			return
		case now := <-timer.C:
			jitter := now.Sub(expected)
			if jitter < 0 {
				jitter = 0
			}
			s.Record(jitter)
			expected = now.Add(s.cfg.Interval)
			timer.Reset(s.cfg.Interval)
		}
	}
}

// Record injects a measured hiccup sample. Exported for deterministic testing.
func (s *HiccupSampler) Record(jitter time.Duration) {
	if jitter < 0 {
		jitter = 0
	}
	ns := float64(jitter.Nanoseconds())

	s.mu.Lock()
	if s.samples == 0 {
		s.ewma = ns
		s.peak = ns
	} else {
		s.ewma = s.cfg.Alpha*ns + (1.0-s.cfg.Alpha)*s.ewma
		decayedPeak := s.peak * s.cfg.PeakDecay
		if ns > decayedPeak {
			s.peak = ns
		} else {
			s.peak = decayedPeak
		}
	}
	s.last = jitter
	s.samples++
	s.mu.Unlock()
}

// Pressure returns a normalized saturation signal in [0.0, 1.0].
func (s *HiccupSampler) Pressure() float64 {
	s.mu.RLock()
	ewma := s.ewma
	peak := s.peak
	s.mu.RUnlock()
	return s.computePressure(ewma, peak)
}

func (s *HiccupSampler) computePressure(ewma, peak float64) float64 {
	// Blend smoothed EWMA (70%) with decaying peak (30%) so sudden GC pauses
	// register quickly without keeping the limit suppressed indefinitely.
	effective := 0.7*ewma + 0.3*peak
	thresh := float64(s.cfg.Threshold.Nanoseconds())
	crit := float64(s.cfg.Critical.Nanoseconds())
	if effective <= thresh {
		return 0.0
	}
	if effective >= crit {
		return 1.0
	}
	return (effective - thresh) / (crit - thresh)
}

// Snapshot returns the current hiccup statistics.
func (s *HiccupSampler) Snapshot() HiccupSnapshot {
	s.mu.RLock()
	ewma := s.ewma
	peak := s.peak
	last := s.last
	samples := s.samples
	s.mu.RUnlock()

	return HiccupSnapshot{
		EWMA:     time.Duration(ewma),
		Peak:     time.Duration(peak),
		Last:     last,
		Pressure: s.computePressure(ewma, peak),
		Samples:  samples,
	}
}

// Stop terminates the background sampling goroutine and waits for exit.
func (s *HiccupSampler) Stop() {
	s.stopOnce.Do(func() {
		close(s.stopCh)
	})
	s.wg.Wait()
}
