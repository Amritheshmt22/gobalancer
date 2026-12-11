// Package health runs active health checks.
//
// The passive failure counter in the pool only learns about a backend when a
// real request fails. The checker is the other half: it polls each backend's
// health path on a timer and sets its state directly, so a backend that comes
// back up rejoins without waiting for a client to be the guinea pig.
package health

import (
	"context"
	"log"
	"net/http"
	"sync"
	"time"

	"gobalancer/internal/pool"
)

// Checker polls the backends of one pool.
type Checker struct {
	pool     *pool.Pool
	path     string
	interval time.Duration
	timeout  time.Duration
	client   *http.Client
	logger   *log.Logger
}

// New builds a checker. An empty path disables it.
func New(p *pool.Pool, path string, interval, timeout time.Duration, logger *log.Logger) *Checker {
	if logger == nil {
		logger = log.New(log.Writer(), "", log.LstdFlags)
	}
	return &Checker{
		pool:     p,
		path:     path,
		interval: interval,
		timeout:  timeout,
		client:   &http.Client{Timeout: timeout},
		logger:   logger,
	}
}

// Run checks once immediately, then on every interval until ctx is done.
func (c *Checker) Run(ctx context.Context) {
	if c.path == "" {
		return
	}
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()

	c.CheckOnce(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.CheckOnce(ctx)
		}
	}
}

// CheckOnce probes every backend concurrently and returns the number healthy.
func (c *Checker) CheckOnce(ctx context.Context) int {
	backends := c.pool.Backends()
	var wg sync.WaitGroup
	var mu sync.Mutex
	healthy := 0

	for _, b := range backends {
		wg.Add(1)
		go func(b *pool.Backend) {
			defer wg.Done()
			ok := c.probe(ctx, b)
			if ok {
				b.SetState(pool.StateUp)
				mu.Lock()
				healthy++
				mu.Unlock()
				return
			}
			b.SetState(pool.StateDown)
			c.logger.Printf("health check failed for %s", b)
		}(b)
	}
	wg.Wait()
	return healthy
}

func (c *Checker) probe(ctx context.Context, b *pool.Backend) bool {
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	url := b.URL.Scheme + "://" + b.URL.Host + c.path
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return false
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}
