package pool

import (
	"errors"
	"testing"
	"time"
)

func mustBackend(t *testing.T, url string, weight int) *Backend {
	t.Helper()
	b, err := NewBackend(url, weight)
	if err != nil {
		t.Fatalf("NewBackend(%q): %v", url, err)
	}
	return b
}

func newPool(t *testing.T, urls ...string) *Pool {
	t.Helper()
	p := New(RoundRobin, 3, 30*time.Second)
	for _, u := range urls {
		p.Add(mustBackend(t, u, 1))
	}
	return p
}

func TestRoundRobinIsEven(t *testing.T) {
	p := newPool(t, "http://a:1", "http://b:2", "http://c:3")
	counts := map[string]int{}
	for i := 0; i < 9; i++ {
		b, err := p.Pick(nil)
		if err != nil {
			t.Fatalf("Pick: %v", err)
		}
		counts[b.String()]++
	}
	for url, n := range counts {
		if n != 3 {
			t.Errorf("%s got %d picks, want 3 (counts: %v)", url, n, counts)
		}
	}
}

func TestSmoothWeightedRoundRobin(t *testing.T) {
	p := New(RoundRobin, 3, time.Second)
	heavy := mustBackend(t, "http://heavy:1", 3)
	light := mustBackend(t, "http://light:2", 1)
	p.Add(heavy)
	p.Add(light)

	counts := map[string]int{}
	sequence := []string{}
	for i := 0; i < 8; i++ {
		b, err := p.Pick(nil)
		if err != nil {
			t.Fatalf("Pick: %v", err)
		}
		counts[b.String()]++
		sequence = append(sequence, b.String())
	}
	if counts["http://heavy:1"] != 6 || counts["http://light:2"] != 2 {
		t.Fatalf("weighted split = %v, want 6 heavy / 2 light", counts)
	}
	// Smooth weighting must interleave: never two lights in a row here.
	if sequence[0] == sequence[1] && sequence[0] == "http://light:2" {
		t.Fatalf("light backend picked twice in a row: %v", sequence)
	}
}

func TestLeastConnPrefersIdleBackend(t *testing.T) {
	p := New(LeastConn, 3, time.Second)
	busy := mustBackend(t, "http://busy:1", 1)
	idle := mustBackend(t, "http://idle:2", 1)
	p.Add(busy)
	p.Add(idle)

	busy.Acquire() // busy now has one request in flight
	for i := 0; i < 5; i++ {
		b, err := p.Pick(nil)
		if err != nil {
			t.Fatalf("Pick: %v", err)
		}
		if b != idle {
			t.Fatalf("picked %s, want the idle backend", b)
		}
	}
	busy.Release()
}

func TestFailuresStartCooldownThenExpire(t *testing.T) {
	now := time.Unix(1000, 0)
	p := New(RoundRobin, 2, 30*time.Second)
	p.SetClock(func() time.Time { return now })

	b := mustBackend(t, "http://a:1", 1)
	p.Add(b)

	p.RecordFailure(b)
	if !b.Available(now) {
		t.Fatal("one failure should not take the backend out")
	}
	p.RecordFailure(b)
	if b.Available(now) {
		t.Fatal("two failures should start the cooldown")
	}
	if _, err := p.Pick(nil); !errors.Is(err, ErrNoBackend) {
		t.Fatalf("Pick during cooldown = %v, want ErrNoBackend", err)
	}

	now = now.Add(31 * time.Second)
	if !b.Available(now) {
		t.Fatal("cooldown should expire on its own")
	}
	if _, err := p.Pick(nil); err != nil {
		t.Fatalf("Pick after cooldown: %v", err)
	}
}

func TestSuccessClearsCooldown(t *testing.T) {
	now := time.Unix(1000, 0)
	p := New(RoundRobin, 1, time.Hour)
	p.SetClock(func() time.Time { return now })

	b := mustBackend(t, "http://a:1", 1)
	p.Add(b)
	p.RecordFailure(b)
	if b.Available(now) {
		t.Fatal("threshold of 1 should take the backend out")
	}
	b.RecordSuccess()
	if !b.Available(now) {
		t.Fatal("a success should bring it straight back")
	}
}

func TestHealthCheckerStateWins(t *testing.T) {
	p := newPool(t, "http://a:1")
	b := p.Backends()[0]
	b.SetState(StateDown)
	if _, err := p.Pick(nil); !errors.Is(err, ErrNoBackend) {
		t.Fatalf("Pick with a down backend = %v, want ErrNoBackend", err)
	}
	b.SetState(StateUp)
	if _, err := p.Pick(nil); err != nil {
		t.Fatalf("Pick after recovery: %v", err)
	}
}

func TestPickSkipsExcludedBackends(t *testing.T) {
	p := newPool(t, "http://a:1", "http://b:2")
	first, err := p.Pick(nil)
	if err != nil {
		t.Fatalf("Pick: %v", err)
	}
	second, err := p.Pick(map[string]struct{}{first.String(): {}})
	if err != nil {
		t.Fatalf("Pick excluding first: %v", err)
	}
	if second == first {
		t.Fatal("excluded backend was picked again")
	}
}

func TestStatsCounters(t *testing.T) {
	p := newPool(t, "http://a:1")
	b := p.Backends()[0]
	b.Acquire()
	b.Release()
	p.RecordFailure(b)

	stats := p.Stats()
	if len(stats) != 1 {
		t.Fatalf("got %d stats, want 1", len(stats))
	}
	if stats[0].Requests != 1 || stats[0].Errors != 1 || stats[0].Active != 0 {
		t.Fatalf("unexpected stats: %+v", stats[0])
	}
}

func TestNewBackendRejectsBadURL(t *testing.T) {
	if _, err := NewBackend("not a url", 1); err == nil {
		t.Fatal("expected an error for a bare string")
	}
	if _, err := NewBackend("http://ok:1", 0); err != nil {
		t.Fatalf("weight 0 should default, got %v", err)
	}
}
