package proxy

import (
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"gobalancer/internal/pool"
	"gobalancer/internal/ratelimit"
)

func quietLogger() *log.Logger { return log.New(io.Discard, "", 0) }

// countingBackend starts a server that answers 200 and counts hits.
func countingBackend(t *testing.T, name string) (*httptest.Server, *int32) {
	t.Helper()
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		_, _ = io.WriteString(w, name)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func addBackend(t *testing.T, p *pool.Pool, url string, weight int) *pool.Backend {
	t.Helper()
	b, err := pool.NewBackend(url, weight)
	if err != nil {
		t.Fatalf("NewBackend(%q): %v", url, err)
	}
	p.Add(b)
	return b
}

func serve(h *Handler, path string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestRoutesAcrossBackends(t *testing.T) {
	first, firstHits := countingBackend(t, "first")
	second, secondHits := countingBackend(t, "second")

	p := pool.New(pool.RoundRobin, 3, time.Minute)
	addBackend(t, p, first.URL, 1)
	addBackend(t, p, second.URL, 1)
	h := New(p, Options{Logger: quietLogger()})

	for i := 0; i < 4; i++ {
		if rec := serve(h, "/", nil); rec.Code != http.StatusOK {
			t.Fatalf("request %d: status %d", i, rec.Code)
		}
	}
	if got := atomic.LoadInt32(firstHits); got != 2 {
		t.Errorf("first backend got %d requests, want 2", got)
	}
	if got := atomic.LoadInt32(secondHits); got != 2 {
		t.Errorf("second backend got %d requests, want 2", got)
	}
}

func TestRetriesAfterTransportError(t *testing.T) {
	// A server that is started and immediately closed gives a URL that refuses
	// connections - a realistic "backend just died" case.
	dead := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	deadURL := dead.URL
	dead.Close()

	live, _ := countingBackend(t, "live")

	p := pool.New(pool.RoundRobin, 3, time.Minute)
	addBackend(t, p, deadURL, 1)
	addBackend(t, p, live.URL, 1)
	h := New(p, Options{MaxRetries: 1, Logger: quietLogger()})

	rec := serve(h, "/", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 after retry", rec.Code)
	}
	if body := rec.Body.String(); body != "live" {
		t.Fatalf("body = %q, want the live backend's response", body)
	}
}

func TestBadGatewayWhenEveryAttemptFails(t *testing.T) {
	deadOne := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	deadTwo := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	urls := []string{deadOne.URL, deadTwo.URL}
	deadOne.Close()
	deadTwo.Close()

	p := pool.New(pool.RoundRobin, 3, time.Minute)
	for _, u := range urls {
		addBackend(t, p, u, 1)
	}
	h := New(p, Options{MaxRetries: 1, Logger: quietLogger()})

	if rec := serve(h, "/", nil); rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}
}

func TestServiceUnavailableWithNoHealthyBackend(t *testing.T) {
	srv, _ := countingBackend(t, "only")
	p := pool.New(pool.RoundRobin, 3, time.Minute)
	b := addBackend(t, p, srv.URL, 1)
	h := New(p, Options{Logger: quietLogger()})

	b.SetState(pool.StateDown)
	rec := serve(h, "/", nil)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
}

func TestClientErrorsPassThrough(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, "missing")
	}))
	t.Cleanup(srv.Close)

	p := pool.New(pool.RoundRobin, 3, time.Minute)
	b := addBackend(t, p, srv.URL, 1)
	h := New(p, Options{Logger: quietLogger()})

	rec := serve(h, "/nope", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 passed through", rec.Code)
	}
	if state := b.Snapshot().State; state != pool.StateUp {
		t.Fatalf("backend state = %s, want up (4xx is the client's fault)", state)
	}
}

func TestServerErrorsTripCooldown(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)

	p := pool.New(pool.RoundRobin, 2, time.Minute)
	addBackend(t, p, srv.URL, 1)
	h := New(p, Options{Logger: quietLogger()})

	if rec := serve(h, "/", nil); rec.Code != http.StatusInternalServerError {
		t.Fatalf("first status = %d, want 500", rec.Code)
	}
	if rec := serve(h, "/", nil); rec.Code != http.StatusInternalServerError {
		t.Fatalf("second status = %d, want 500", rec.Code)
	}
	// Two consecutive 500s trip the threshold, so the next request has nowhere
	// to go even though the backend is still running.
	if rec := serve(h, "/", nil); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("third status = %d, want 503", rec.Code)
	}
	if got := atomic.LoadInt32(&hits); got != 2 {
		t.Fatalf("backend saw %d requests, want 2 (it should be out of rotation)", got)
	}
}

func TestRateLimitReturns429(t *testing.T) {
	srv, hits := countingBackend(t, "limited")
	p := pool.New(pool.RoundRobin, 3, time.Minute)
	addBackend(t, p, srv.URL, 1)
	h := New(p, Options{
		RateLimiter: ratelimit.NewWithClock(0, 1, func() time.Time { return time.Unix(0, 0) }),
		Logger:      quietLogger(),
	})

	if rec := serve(h, "/", nil); rec.Code != http.StatusOK {
		t.Fatalf("first request status = %d, want 200", rec.Code)
	}
	rec := serve(h, "/", nil)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second request status = %d, want 429", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Error("429 should carry Retry-After")
	}
	if got := atomic.LoadInt32(hits); got != 1 {
		t.Fatalf("backend saw %d requests, want 1", got)
	}
}

func TestRateLimitUsesForwardedFor(t *testing.T) {
	srv, _ := countingBackend(t, "ok")
	p := pool.New(pool.RoundRobin, 3, time.Minute)
	addBackend(t, p, srv.URL, 1)
	h := New(p, Options{
		RateLimiter: ratelimit.NewWithClock(0, 1, func() time.Time { return time.Unix(0, 0) }),
		Logger:      quietLogger(),
	})

	alice := map[string]string{"X-Forwarded-For": "203.0.113.9, 10.0.0.1"}
	bob := map[string]string{"X-Forwarded-For": "198.51.100.4"}

	if rec := serve(h, "/", alice); rec.Code != http.StatusOK {
		t.Fatalf("alice first = %d", rec.Code)
	}
	if rec := serve(h, "/", alice); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("alice second = %d, want 429", rec.Code)
	}
	if rec := serve(h, "/", bob); rec.Code != http.StatusOK {
		t.Fatalf("bob first = %d, want 200 (separate bucket)", rec.Code)
	}
}

func TestForwardsPathAndHeaders(t *testing.T) {
	var gotPath, gotForwarded string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotForwarded = r.Header.Get("X-Forwarded-Host")
	}))
	t.Cleanup(srv.Close)

	p := pool.New(pool.RoundRobin, 3, time.Minute)
	addBackend(t, p, srv.URL, 1)
	h := New(p, Options{Logger: quietLogger()})

	if rec := serve(h, "/api/items?q=1", nil); rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if gotPath != "/api/items" {
		t.Errorf("path = %q, want /api/items", gotPath)
	}
	if gotForwarded == "" {
		t.Error("X-Forwarded-Host should be set on the upstream request")
	}
}
