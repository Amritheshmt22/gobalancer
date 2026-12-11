package pool

import (
	"errors"
	"sync"
	"time"
)

// ErrNoBackend means every backend is down or cooling off.
var ErrNoBackend = errors.New("no healthy backends available")

// Strategy names a selection algorithm.
type Strategy string

const (
	RoundRobin Strategy = "round_robin"
	LeastConn  Strategy = "least_conn"
)

// ParseStrategy validates a strategy name from the config.
func ParseStrategy(name string) (Strategy, error) {
	switch Strategy(name) {
	case RoundRobin:
		return RoundRobin, nil
	case LeastConn:
		return LeastConn, nil
	}
	return "", errors.New("unknown strategy: " + name)
}

// Pool holds the backends and the strategy used to pick between them.
type Pool struct {
	mu               sync.Mutex
	backends         []*Backend
	strategy         Strategy
	failureThreshold int
	cooldown         time.Duration
	now              func() time.Time
}

// New builds an empty pool. failureThreshold consecutive failures take a
// backend out of rotation for cooldown.
func New(strategy Strategy, failureThreshold int, cooldown time.Duration) *Pool {
	if failureThreshold <= 0 {
		failureThreshold = 3
	}
	return &Pool{
		strategy:         strategy,
		failureThreshold: failureThreshold,
		cooldown:         cooldown,
		now:              time.Now,
	}
}

// SetClock replaces the clock. Tests use it to skip cooldown waits.
func (p *Pool) SetClock(now func() time.Time) {
	p.mu.Lock()
	p.now = now
	p.mu.Unlock()
}

// Add appends a backend.
func (p *Pool) Add(b *Backend) {
	p.mu.Lock()
	p.backends = append(p.backends, b)
	p.mu.Unlock()
}

// Strategy reports the configured strategy.
func (p *Pool) Strategy() Strategy { return p.strategy }

// Backends returns a copy of the backend slice.
func (p *Pool) Backends() []*Backend {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]*Backend, len(p.backends))
	copy(out, p.backends)
	return out
}

// Pick chooses a backend, skipping any whose URL is in exclude.
func (p *Pool) Pick(exclude map[string]struct{}) (*Backend, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := p.now()
	available := make([]*Backend, 0, len(p.backends))
	for _, b := range p.backends {
		if _, skip := exclude[b.String()]; skip {
			continue
		}
		if b.Available(now) {
			available = append(available, b)
		}
	}
	if len(available) == 0 {
		return nil, ErrNoBackend
	}

	switch p.strategy {
	case LeastConn:
		return pickLeastConn(available), nil
	default:
		return pickSmoothRoundRobin(available), nil
	}
}

// RecordFailure is what the proxy calls when a request to b fails.
func (p *Pool) RecordFailure(b *Backend) {
	p.mu.Lock()
	threshold, cooldown, now := p.failureThreshold, p.cooldown, p.now()
	p.mu.Unlock()
	b.RecordFailure(threshold, cooldown, now)
}

// HealthyCount counts backends currently able to take traffic.
func (p *Pool) HealthyCount() int {
	now := p.now()
	count := 0
	for _, b := range p.Backends() {
		if b.Available(now) {
			count++
		}
	}
	return count
}

// Stats snapshots every backend.
func (p *Pool) Stats() []Stats {
	backends := p.Backends()
	out := make([]Stats, len(backends))
	for i, b := range backends {
		out[i] = b.Snapshot()
	}
	return out
}

// pickSmoothRoundRobin is nginx's algorithm: each pick adds the weight to a
// running total and takes the largest, then subtracts the total weight from
// the winner. Over one cycle each backend is chosen exactly weight times, and
// the choices are spread out instead of arriving in a burst.
func pickSmoothRoundRobin(candidates []*Backend) *Backend {
	total := 0
	var best *Backend
	for _, b := range candidates {
		b.mu.Lock()
		b.currentWeight += b.Weight
		total += b.Weight
		if best == nil || b.currentWeight > best.currentWeight {
			best = b
		}
		b.mu.Unlock()
	}
	if best == nil {
		return nil
	}
	best.mu.Lock()
	best.currentWeight -= total
	best.mu.Unlock()
	return best
}

// pickLeastConn prefers the backend with the fewest requests in flight,
// breaking ties on total requests so load stays even across equal backends.
func pickLeastConn(candidates []*Backend) *Backend {
	var best *Backend
	var bestActive int
	var bestRequests int64
	for _, b := range candidates {
		b.mu.Lock()
		active, requests := b.active, b.requests
		b.mu.Unlock()
		if best == nil || active < bestActive || (active == bestActive && requests < bestRequests) {
			best, bestActive, bestRequests = b, active, requests
		}
	}
	return best
}
