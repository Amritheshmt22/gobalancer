package health

import (
	"context"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"gobalancer/internal/pool"
)

func statusServer(t *testing.T, code *int32) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(int(atomic.LoadInt32(code)))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestCheckOnceSetsBackendStates(t *testing.T) {
	healthyCode := int32(http.StatusOK)
	brokenCode := int32(http.StatusServiceUnavailable)

	healthy := statusServer(t, &healthyCode)
	broken := statusServer(t, &brokenCode)

	p := pool.New(pool.RoundRobin, 3, time.Minute)
	good, err := pool.NewBackend(healthy.URL, 1)
	if err != nil {
		t.Fatal(err)
	}
	bad, err := pool.NewBackend(broken.URL, 1)
	if err != nil {
		t.Fatal(err)
	}
	p.Add(good)
	p.Add(bad)

	checker := New(p, "/healthz", time.Second, 500*time.Millisecond, log.New(io.Discard, "", 0))
	if healthyCount := checker.CheckOnce(context.Background()); healthyCount != 1 {
		t.Fatalf("healthy count = %d, want 1", healthyCount)
	}
	if state := good.Snapshot().State; state != pool.StateUp {
		t.Errorf("good backend state = %s, want up", state)
	}
	if state := bad.Snapshot().State; state != pool.StateDown {
		t.Errorf("bad backend state = %s, want down", state)
	}
}

func TestBackendRejoinsWhenItRecovers(t *testing.T) {
	code := int32(http.StatusServiceUnavailable)
	srv := statusServer(t, &code)

	p := pool.New(pool.RoundRobin, 3, time.Minute)
	b, err := pool.NewBackend(srv.URL, 1)
	if err != nil {
		t.Fatal(err)
	}
	p.Add(b)

	checker := New(p, "/healthz", time.Second, 500*time.Millisecond, log.New(io.Discard, "", 0))
	checker.CheckOnce(context.Background())
	if state := b.Snapshot().State; state != pool.StateDown {
		t.Fatalf("state = %s, want down", state)
	}

	atomic.StoreInt32(&code, http.StatusOK)
	checker.CheckOnce(context.Background())
	if state := b.Snapshot().State; state != pool.StateUp {
		t.Fatalf("state = %s, want up after recovery", state)
	}
}

func TestCheckOnceHandlesUnreachableBackend(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := srv.URL
	srv.Close() // nothing is listening any more

	p := pool.New(pool.RoundRobin, 3, time.Minute)
	b, err := pool.NewBackend(url, 1)
	if err != nil {
		t.Fatal(err)
	}
	p.Add(b)

	checker := New(p, "/healthz", time.Second, 200*time.Millisecond, log.New(io.Discard, "", 0))
	if got := checker.CheckOnce(context.Background()); got != 0 {
		t.Fatalf("healthy count = %d, want 0", got)
	}
	if state := b.Snapshot().State; state != pool.StateDown {
		t.Fatalf("state = %s, want down", state)
	}
}

func TestRunStopsOnContextCancel(t *testing.T) {
	code := int32(http.StatusOK)
	srv := statusServer(t, &code)
	p := pool.New(pool.RoundRobin, 3, time.Minute)
	b, err := pool.NewBackend(srv.URL, 1)
	if err != nil {
		t.Fatal(err)
	}
	p.Add(b)

	checker := New(p, "/healthz", 10*time.Millisecond, 100*time.Millisecond, log.New(io.Discard, "", 0))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		checker.Run(ctx)
		close(done)
	}()

	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not return after the context was cancelled")
	}
}

func TestEmptyPathDisablesChecker(t *testing.T) {
	p := pool.New(pool.RoundRobin, 3, time.Minute)
	checker := New(p, "", time.Second, time.Second, log.New(io.Discard, "", 0))
	done := make(chan struct{})
	go func() {
		checker.Run(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("Run with an empty path should return immediately")
	}
}
