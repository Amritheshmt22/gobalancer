package ratelimit

import (
	"testing"
	"time"
)

func TestBurstThenDeny(t *testing.T) {
	l := NewWithClock(1, 3, func() time.Time { return time.Unix(0, 0) })
	for i := 0; i < 3; i++ {
		if !l.Allow("ip") {
			t.Fatalf("request %d should be allowed within the burst", i+1)
		}
	}
	if l.Allow("ip") {
		t.Fatal("fourth request should be rate limited")
	}
}

func TestRefillOverTime(t *testing.T) {
	now := time.Unix(0, 0)
	l := NewWithClock(2, 1, func() time.Time { return now }) // 2 tokens/second, burst 1

	if !l.Allow("ip") {
		t.Fatal("first request should pass")
	}
	if l.Allow("ip") {
		t.Fatal("second request should be limited")
	}
	now = now.Add(500 * time.Millisecond) // one token's worth
	if !l.Allow("ip") {
		t.Fatal("request after refill should pass")
	}
}

func TestKeysAreIndependent(t *testing.T) {
	l := NewWithClock(0, 1, func() time.Time { return time.Unix(0, 0) })
	if !l.Allow("a") {
		t.Fatal("a should pass")
	}
	if !l.Allow("b") {
		t.Fatal("b has its own bucket")
	}
	if l.Allow("a") {
		t.Fatal("a is now empty")
	}
}

func TestCleanupDropsIdleBuckets(t *testing.T) {
	now := time.Unix(0, 0)
	l := NewWithClock(1, 1, func() time.Time { return now })
	l.Allow("old")
	now = now.Add(2 * time.Minute)
	l.Allow("fresh")

	if removed := l.Cleanup(time.Minute); removed != 1 {
		t.Fatalf("removed = %d, want 1", removed)
	}
	if l.Size() != 1 {
		t.Fatalf("size = %d, want 1", l.Size())
	}
}

func TestZeroRateNeverRefills(t *testing.T) {
	now := time.Unix(0, 0)
	l := NewWithClock(0, 1, func() time.Time { return now })
	if !l.Allow("ip") {
		t.Fatal("first request should pass")
	}
	now = now.Add(time.Hour)
	if l.Allow("ip") {
		t.Fatal("a zero rate must never refill")
	}
}
