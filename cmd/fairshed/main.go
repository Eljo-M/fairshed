package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Eljo-M/fairshed/internal/proxy"
)

func main() {
	var (
		listenAddr   = flag.String("listen", ":8080", "Address to listen on")
		upstreamRaw  = flag.String("upstream", "http://127.0.0.1:9000", "Upstream backend URL")
		shadowMode   = flag.Bool("shadow", false, "Enable dark-launch shadow mode (log would-be sheds without dropping)")
		minLimit     = flag.Int("min-limit", 4, "Minimum dynamic in-flight concurrency limit")
		maxLimit     = flag.Int("max-limit", 256, "Maximum dynamic in-flight concurrency limit")
		initLimit    = flag.Int("initial-limit", 32, "Initial dynamic in-flight concurrency limit")
		totalShards  = flag.Int("shards", 16, "Total virtual shuffle shards (N)")
		tenantShards = flag.Int("shards-per-tenant", 2, "Virtual shards assigned per tenant (k)")
		noisyMult    = flag.Float64("noisy-multiplier", 2.2, "Fair-share multiplier for noisy-neighbor detection")
	)
	flag.Parse()

	upstreamURL, err := url.Parse(*upstreamRaw)
	if err != nil || upstreamURL.Scheme == "" || upstreamURL.Host == "" {
		log.Fatalf("invalid -upstream URL %q: %v", *upstreamRaw, err)
	}

	logger := log.New(os.Stdout, "[fairshed] ", log.LstdFlags|log.Lmicroseconds)

	cfg := proxy.DefaultConfig(upstreamURL)
	cfg.ShadowMode = *shadowMode
	cfg.Logger = logger
	cfg.PID.MinLimit = *minLimit
	cfg.PID.MaxLimit = *maxLimit
	cfg.PID.InitialLimit = *initLimit
	cfg.Shard.TotalShards = *totalShards
	cfg.Shard.ShardsPerTenant = *tenantShards
	cfg.Tenant.NoisyMultiplier = *noisyMult

	p, err := proxy.New(cfg)
	if err != nil {
		log.Fatalf("failed to initialize fairshed proxy: %v", err)
	}
	defer p.Close()

	srv := &http.Server{
		Addr:              *listenAddr,
		Handler:           p,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Printf("listening on %s -> upstream %s (shadow=%v, limits=[%d,%d], shards=%d/%d)",
			*listenAddr, upstreamURL.String(), *shadowMode, *minLimit, *maxLimit, *tenantShards, *totalShards)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		logger.Printf("received signal %s, shutting down gracefully", sig)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	case err := <-errCh:
		log.Fatalf("server error: %v", err)
	}
}
