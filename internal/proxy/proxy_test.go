package proxy

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestProxyHealthAndMetricsEndpoints(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer upstream.Close()

	u, _ := url.Parse(upstream.URL)
	p, err := New(DefaultConfig(u))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close()

	srv := httptest.NewServer(p)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz failed: err=%v resp=%v", err, resp)
	}
	_ = resp.Body.Close()

	// Send one proxied request, then check /metrics JSON.
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/ping", nil)
	req.Header.Set(HeaderTenantID, "tenant-a")
	req.Header.Set(HeaderPriorityTier, "t0")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("proxied request failed: err=%v resp=%v", err, resp)
	}
	if resp.Header.Get(HeaderDecision) != "admit" {
		t.Fatalf("expected X-FairShed-Decision=admit, got %q", resp.Header.Get(HeaderDecision))
	}
	_ = resp.Body.Close()

	mResp, err := http.Get(srv.URL + "/metrics")
	if err != nil || mResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics failed: err=%v", err)
	}
	defer mResp.Body.Close()
	var snap FullMetricsSnapshot
	if err := json.NewDecoder(mResp.Body).Decode(&snap); err != nil {
		t.Fatalf("decode /metrics JSON: %v", err)
	}
	if snap.Proxy.TotalRequests != 1 || snap.Proxy.Admitted != 1 {
		t.Fatalf("unexpected metrics counts: %+v", snap.Proxy)
	}
}

func TestProxyShadowModeLogsWithoutDropping(t *testing.T) {
	// Slow upstream holding slots so concurrency limit of 1 triggers shedding.
	gate := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-gate
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	u, _ := url.Parse(upstream.URL)
	var logBuf bytes.Buffer
	cfg := DefaultConfig(u)
	cfg.ShadowMode = true
	cfg.Logger = log.New(&logBuf, "", 0)
	cfg.PID.MinLimit = 1
	cfg.PID.MaxLimit = 1
	cfg.PID.InitialLimit = 1
	cfg.Queue.MaxTotalDepth = 1
	cfg.Queue.Targets[5] = 1 * time.Millisecond
	cfg.Queue.Intervals[5] = 1 * time.Millisecond

	p, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close()

	srv := httptest.NewServer(p)
	defer srv.Close()

	var wg sync.WaitGroup
	var okCount int32
	var shadowHeaderCount int32
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodGet, srv.URL+"/work", nil)
			req.Header.Set(HeaderTenantID, "tenant-shadow")
			req.Header.Set(HeaderPriorityTier, "t5")
			resp, err := http.DefaultClient.Do(req)
			if err == nil {
				if resp.StatusCode == http.StatusOK {
					atomic.AddInt32(&okCount, 1)
				}
				if resp.Header.Get(HeaderDecision) == "shadow-shed" {
					atomic.AddInt32(&shadowHeaderCount, 1)
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
		}()
	}

	time.Sleep(40 * time.Millisecond)
	close(gate)
	wg.Wait()

	if okCount != 4 {
		t.Fatalf("shadow mode must forward all requests without dropping: got %d/4 HTTP 200", okCount)
	}
	snap := p.MetricsSnapshot()
	if snap.Proxy.ShadowWouldShed == 0 || shadowHeaderCount == 0 {
		t.Fatalf("expected shadow mode to record would-be sheds: metric=%d headers=%d", snap.Proxy.ShadowWouldShed, shadowHeaderCount)
	}
	if !strings.Contains(logBuf.String(), "shadow_shed") {
		t.Fatalf("expected shadow_shed log output, got %q", logBuf.String())
	}
}

func TestProxyFailOpenCircuitBreakerOnInternalPanic(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("upstream-ok"))
	}))
	defer upstream.Close()

	u, _ := url.Parse(upstream.URL)
	var shouldPanic int32 = 1
	cfg := DefaultConfig(u)
	cfg.Breaker.ErrorThreshold = 2
	cfg.Breaker.Cooldown = 30 * time.Millisecond
	cfg.InjectPanicHook = func() {
		if atomic.LoadInt32(&shouldPanic) == 1 {
			panic("simulated admission controller fault")
		}
	}

	p, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close()

	srv := httptest.NewServer(p)
	defer srv.Close()

	// First 2 requests hit panic, recover, and still succeed via fail-open.
	for i := 0; i < 3; i++ {
		resp, err := http.Get(srv.URL + "/api/critical")
		if err != nil {
			t.Fatalf("request %d failed: %v", i, err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("request %d status = %d, want 200 (fail-open)", i, resp.StatusCode)
		}
		if resp.Header.Get(HeaderDecision) != "fail-open" {
			t.Fatalf("request %d expected fail-open decision, got %q", i, resp.Header.Get(HeaderDecision))
		}
		_ = resp.Body.Close()
	}

	if st := p.Breaker().Snapshot().State; st != BreakerOpen {
		t.Fatalf("expected breaker state Open after repeated internal panics, got %s", st)
	}

	// Clear fault, wait for cooldown, and verify automatic recovery back to Closed.
	atomic.StoreInt32(&shouldPanic, 0)
	time.Sleep(45 * time.Millisecond)

	resp, err := http.Get(srv.URL + "/api/critical")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("post-cooldown request failed: %v", err)
	}
	if resp.Header.Get(HeaderDecision) != "admit" {
		t.Fatalf("expected recovery to normal admit after cooldown, got %q", resp.Header.Get(HeaderDecision))
	}
	_ = resp.Body.Close()

	if st := p.Breaker().Snapshot().State; st != BreakerClosed {
		t.Fatalf("expected breaker state Closed after successful probe, got %s", st)
	}
}

func TestProxyNoisyNeighborIsolationEndToEnd(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(10 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	u, _ := url.Parse(upstream.URL)
	cfg := DefaultConfig(u)
	cfg.PID.MinLimit = 6
	cfg.PID.MaxLimit = 12
	cfg.PID.InitialLimit = 8
	cfg.Tenant.NoisyMultiplier = 2.0
	cfg.Tenant.MinNoisyRPS = 10.0

	p, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close()

	srv := httptest.NewServer(p)
	defer srv.Close()

	var wg sync.WaitGroup
	var goodOK, goodTotal, badShed, badTotal int64

	// 6 healthy tenants sending gentle t0 traffic.
	for i := 0; i < 6; i++ {
		wg.Add(1)
		tid := "good-" + string(rune('a'+i))
		go func(id string) {
			defer wg.Done()
			for r := 0; r < 10; r++ {
				atomic.AddInt64(&goodTotal, 1)
				req, _ := http.NewRequest(http.MethodGet, srv.URL+"/api", nil)
				req.Header.Set(HeaderTenantID, id)
				req.Header.Set(HeaderPriorityTier, "t0")
				resp, err := http.DefaultClient.Do(req)
				if err == nil {
					if resp.StatusCode == http.StatusOK {
						atomic.AddInt64(&goodOK, 1)
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				}
				time.Sleep(15 * time.Millisecond)
			}
		}(tid)
	}

	// 1 noisy neighbor blasting concurrent requests.
	for w := 0; w < 12; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r := 0; r < 12; r++ {
				atomic.AddInt64(&badTotal, 1)
				req, _ := http.NewRequest(http.MethodGet, srv.URL+"/api", nil)
				req.Header.Set(HeaderTenantID, "noisy-abuser")
				req.Header.Set(HeaderPriorityTier, "t3")
				resp, err := http.DefaultClient.Do(req)
				if err == nil {
					if resp.StatusCode != http.StatusOK {
						atomic.AddInt64(&badShed, 1)
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				}
			}
		}()
	}

	wg.Wait()

	goodRate := float64(goodOK) / float64(goodTotal)
	badShedRate := float64(badShed) / float64(badTotal)
	if goodRate < 0.85 {
		t.Fatalf("healthy tenant availability too low under noisy attack: %.2f%% (%d/%d)", goodRate*100, goodOK, goodTotal)
	}
	if badShedRate < 0.30 {
		t.Fatalf("expected significant shedding of noisy neighbor, got %.2f%% (%d/%d)", badShedRate*100, badShed, badTotal)
	}
}
