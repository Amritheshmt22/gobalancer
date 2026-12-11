// Command gobalancer runs an HTTP load balancer.
//
//	gobalancer -config examples/config.json
//
// It terminates nothing: plain HTTP in, plain HTTP out to the backends.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"gobalancer/internal/config"
	"gobalancer/internal/health"
	"gobalancer/internal/pool"
	"gobalancer/internal/proxy"
	"gobalancer/internal/ratelimit"
)

func main() {
	configPath := flag.String("config", "examples/config.json", "path to the JSON config")
	flag.Parse()

	if err := run(*configPath); err != nil {
		log.Fatalf("gobalancer: %v", err)
	}
}

func run(configPath string) error {
	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}

	strategy, err := pool.ParseStrategy(cfg.Strategy)
	if err != nil {
		return err
	}
	backends := pool.New(strategy, cfg.FailureThreshold, cfg.CooldownDur)
	for _, b := range cfg.Backends {
		backend, err := pool.NewBackend(b.URL, b.Weight)
		if err != nil {
			return err
		}
		backends.Add(backend)
		log.Printf("backend %s weight=%d", backend, backend.Weight)
	}

	logger := log.New(os.Stdout, "", log.LstdFlags)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	checker := health.New(backends, cfg.HealthCheck.Path, cfg.HealthInterval, cfg.HealthTimeout, logger)
	go checker.Run(ctx)

	var limiter *ratelimit.Limiter
	if cfg.RateLimit.RPS > 0 {
		limiter = ratelimit.New(cfg.RateLimit.RPS, cfg.RateLimit.Burst)
		go sweepLimiter(ctx, limiter)
		log.Printf("rate limit: %.2f req/s, burst %d, per client IP", cfg.RateLimit.RPS, cfg.RateLimit.Burst)
	}

	started := time.Now()
	handler := proxy.New(backends, proxy.Options{
		MaxRetries:  cfg.MaxRetries,
		RateLimiter: limiter,
		Logger:      logger,
	})

	mux := http.NewServeMux()
	mux.Handle("/", handler)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if backends.HealthyCount() == 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("no healthy backends\n"))
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(map[string]any{
			"strategy":       string(backends.Strategy()),
			"healthy":        backends.HealthyCount(),
			"uptime_seconds": int(time.Since(started).Seconds()),
			"backends":       backends.Stats(),
		})
	})

	server := &http.Server{
		Addr:              cfg.Listen,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("listening on %s with strategy %s", cfg.Listen, cfg.Strategy)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return fmt.Errorf("listen: %w", err)
	case <-ctx.Done():
	}

	log.Printf("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return server.Shutdown(shutdownCtx)
}

// sweepLimiter keeps the per-IP bucket map from growing without bound.
func sweepLimiter(ctx context.Context, limiter *ratelimit.Limiter) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if removed := limiter.Cleanup(10 * time.Minute); removed > 0 {
				log.Printf("rate limiter: dropped %d idle buckets", removed)
			}
		}
	}
}
