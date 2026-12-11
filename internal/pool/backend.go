// Package pool tracks upstream backends and chooses one for each request.
//
// A backend carries its own health state, counters and the bookkeeping the
// smooth weighted round-robin needs. Everything mutable sits behind one
// mutex per backend so a slow health check never blocks request routing.
package pool

import (
	"fmt"
	"net/url"
	"sync"
	"time"
)

// State is a backend's health as far as the balancer knows.
type State string

const (
	StateUp   State = "up"
	StateDown State = "down"
)

// Backend is one upstream server.
//
// Two independent things can take a backend out of rotation, and they are
// kept apart on purpose:
//
//   - health: what the active health checker last saw. Only the checker sets
//     it, so a checker that says "down" cannot be overridden by a lucky request.
//   - downUntil: a cooldown after too many consecutive failures. It expires on
//     its own, which is what lets a backend come back without an operator.
type Backend struct {
	URL    *url.URL
	Weight int

	mu            sync.Mutex
	health        State
	failures      int // consecutive failures
	downUntil     time.Time
	active        int   // in-flight requests
	requests      int64 // total routed
	errors        int64 // total failures recorded
	currentWeight int   // smooth weighted round-robin accumulator
}

// NewBackend parses a backend URL and applies a default weight.
func NewBackend(raw string, weight int) (*Backend, error) {
	parsed, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("backend %q: %w", raw, err)
	}
	if parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("backend %q is not a full URL (want http://host:port)", raw)
	}
	if weight <= 0 {
		weight = 1
	}
	return &Backend{URL: parsed, Weight: weight, health: StateUp}, nil
}

func (b *Backend) String() string { return b.URL.String() }

// Available reports whether traffic may be sent here right now.
func (b *Backend) Available(now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.availableLocked(now)
}

func (b *Backend) availableLocked(now time.Time) bool {
	if b.health == StateDown {
		return false
	}
	return !now.Before(b.downUntil)
}

// Acquire marks a request as in flight.
func (b *Backend) Acquire() {
	b.mu.Lock()
	b.active++
	b.requests++
	b.mu.Unlock()
}

// Release marks a request as finished.
func (b *Backend) Release() {
	b.mu.Lock()
	if b.active > 0 {
		b.active--
	}
	b.mu.Unlock()
}

// RecordSuccess clears the failure streak and any cooldown.
func (b *Backend) RecordSuccess() {
	b.mu.Lock()
	b.failures = 0
	b.downUntil = time.Time{}
	b.mu.Unlock()
}

// RecordFailure counts a failure and starts a cooldown once the streak
// reaches the threshold. The cooldown expires by itself.
func (b *Backend) RecordFailure(threshold int, cooldown time.Duration, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.errors++
	b.failures++
	if threshold > 0 && b.failures >= threshold {
		b.downUntil = now.Add(cooldown)
	}
}

// SetState is used by the active health checker, which is authoritative.
func (b *Backend) SetState(state State) {
	b.mu.Lock()
	b.health = state
	if state == StateUp {
		b.failures = 0
		b.downUntil = time.Time{}
	}
	b.mu.Unlock()
}

// Stats is a snapshot for the /stats endpoint.
type Stats struct {
	URL      string `json:"url"`
	Weight   int    `json:"weight"`
	State    State  `json:"state"`
	Active   int    `json:"active"`
	Requests int64  `json:"requests"`
	Errors   int64  `json:"errors"`
	Failures int    `json:"consecutive_failures"`
}

// Snapshot returns a consistent copy of the counters.
func (b *Backend) Snapshot() Stats {
	b.mu.Lock()
	defer b.mu.Unlock()

	state := b.health
	if state != StateDown && time.Now().Before(b.downUntil) {
		state = StateDown
	}
	return Stats{
		URL:      b.URL.String(),
		Weight:   b.Weight,
		State:    state,
		Active:   b.active,
		Requests: b.requests,
		Errors:   b.errors,
		Failures: b.failures,
	}
}
