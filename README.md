# gobalancer

An HTTP load balancer and reverse proxy written in Go, standard library only.
It spreads traffic across several backends, watches their health, fails over
when one dies, and rate limits abusive clients. About 1,700 lines of Go including
tests; 32 tests, all passing under `-race`.

```
$ curl -s localhost:18080/stats
{
  "backends": [
    { "url": "http://127.0.0.1:9001", "weight": 3, "state": "up",   "active": 0, "requests": 6, "errors": 0, "consecutive_failures": 0 },
    { "url": "http://127.0.0.1:9002", "weight": 2, "state": "down", "active": 0, "requests": 4, "errors": 0, "consecutive_failures": 0 },
    { "url": "http://127.0.0.1:9003", "weight": 1, "state": "up",   "active": 0, "requests": 2, "errors": 0, "consecutive_failures": 0 }
  ],
  "healthy": 2,
  "strategy": "round_robin",
  "uptime_seconds": 12
}
```

## What it does

- **Two balancing strategies.** `round_robin` uses smooth weighted round-robin
  (nginx's algorithm) so a backend with weight 3 gets three times the traffic
  without arriving in bursts. `least_conn` sends each request to the backend
  with the fewest requests in flight.
- **Active health checks.** A goroutine polls each backend's health path on a
  timer and sets its state directly, so a backend that recovers rejoins on its
  own and a dead one stops receiving traffic even if no client has noticed yet.
- **Passive failure tracking.** Consecutive failures start a cooldown that
  expires by itself. Three 5xx in a row take a backend out for the cooldown
  window without any operator action.
- **Retries on transport failure.** If a backend refuses the connection or
  times out, the request is retried on the next backend - only when nothing has
  been written to the client yet, so a retry can never duplicate a response.
- **Per-client rate limiting.** A token bucket per client IP (honouring
  `X-Forwarded-For`), returning `429` with `Retry-After`. Idle buckets are
  swept so the map cannot grow forever.
- **`/stats` and `/healthz`.** Live JSON counters per backend, and a health
  endpoint that reports 503 when nothing is left in rotation.
- **Graceful shutdown** on SIGINT/SIGTERM, with a 10 second drain.

## How it works

```
client ──▶ Handler (internal/proxy)
              │  1. rate limit by client IP           → 429
              │  2. Pool.Pick(strategy, skip tried)   → 503 if none healthy
              │  3. ReverseProxy to that backend
              │  4. transport error? record failure, retry next backend
              │     5xx? record failure, pass it through
              │     ok? clear the failure streak
              ▼
          backend pool (internal/pool)          health checker (internal/health)
          ├─ smooth weighted round robin        └─ polls /healthz, sets state
          ├─ least connections
          └─ per-backend counters, cooldown
```

Four decisions worth explaining, because they are where the interesting bugs
live:

**A backend has two independent reasons to be out of rotation.** The health
checker owns one (it is authoritative, so a lucky request cannot override it)
and the failure cooldown owns the other (it expires on its own). My first
version used a single `state` field for both, which meant a backend that
tripped the failure threshold stayed down forever - the cooldown could never
expire because the field still said `down`. There is a test for the expiry
(`TestFailuresStartCooldownThenExpire`).

**The retry is possible only because the error handler writes nothing.**
`httputil.ReverseProxy` calls `ErrorHandler` when the upstream connection
fails, before any bytes reach the client. Writing a 502 there would make a
retry impossible (the status line is already sent), so the handler records the
error in a per-attempt value on the request context and lets the retry loop
decide. Once a 5xx response has been written, it is passed straight through.

**Smooth weighted round-robin is not "pick at random by weight".** Each pick
adds every backend's weight to a running total and takes the largest, then
subtracts the total weight from the winner. Over one cycle each backend is
chosen exactly `weight` times, and the choices interleave instead of arriving
in runs of three.

**Rate limiting is keyed on the client, not the connection.** The first hop of
`X-Forwarded-For` is used when present so the balancer still limits correctly
when it sits behind another proxy; otherwise the socket address is used. Two
different clients get independent buckets (tested).

## Key files

| File | What is inside |
| --- | --- |
| `cmd/gobalancer/main.go` | Flags, wiring, `/stats` and `/healthz`, graceful shutdown. |
| `internal/config/config.go` | JSON config, defaults, validation with readable errors. |
| `internal/pool/backend.go` | One backend: health state, cooldown, counters, weighted-RR accumulator. |
| `internal/pool/pool.go` | Backend set, strategy selection, failure recording, stats. |
| `internal/proxy/proxy.go` | The HTTP handler: rate limit, pick, forward, retry, fail over. |
| `internal/health/checker.go` | Concurrent active health checks on a timer. |
| `internal/ratelimit/limiter.go` | Per-key token bucket with an injectable clock and bucket sweeping. |
| `examples/config.json` | Three backends with weights 3:2:1. |
| `internal/*/ *_test.go` | 32 tests: strategies, cooldown expiry, retries, 429s, health recovery. |

## How to run

Needs Go 1.22 or newer. No dependencies.

```bash
# run the tests (add -race to check the concurrency)
go test ./...
go test -race ./...

# build
go build -o gobalancer ./cmd/gobalancer

# run with the example config
./gobalancer -config examples/config.json

# in another terminal
curl -s localhost:8080/          # proxied to a backend
curl -s localhost:8080/stats     # per-backend counters
curl -s localhost:8080/healthz   # 200 while at least one backend is healthy
```

A self-contained demo with three throwaway backends:

```bash
mkdir -p /tmp/b1 /tmp/b2 /tmp/b3
for i in 1 2 3; do echo "hello from backend-$i" > /tmp/b$i/index.html; done
python3 -m http.server 9001 --directory /tmp/b1 &
python3 -m http.server 9002 --directory /tmp/b2 &
python3 -m http.server 9003 --directory /tmp/b3 &
./gobalancer -config examples/config.json     # health path must be "/" for python
for i in $(seq 12); do curl -s localhost:8080/; done | sort | uniq -c
kill %2                                       # one backend dies
curl -s localhost:8080/stats                  # it turns "down" within the check interval
```

Real output from that run (weights 3:2:1):

```
      6 hello from backend-1
      4 hello from backend-2
      2 hello from backend-3

after killing backend-2:
healthy: 2
  http://127.0.0.1:9001 up   requests=6
  http://127.0.0.1:9002 down requests=4
  http://127.0.0.1:9003 up   requests=2

      5 hello from backend-1
      1 hello from backend-3
```

## What I learned

- **Two sources of truth for health need two fields.** Merging "the checker says
  down" and "this is cooling off after failures" into one variable is the bug
  that looks like it works, until the cooldown never ends.
- **Retrying a proxied request is a constraint, not a feature you add.** You can
  only retry while nothing has been written to the client, which is exactly why
  the error handler has to stay silent and let the caller decide.
- **Weighted round-robin needs smoothing to be fair in practice.** Plain
  weighted selection sends three requests to the heavy backend in a row, which
  shows up as a latency spike even though the totals are right.
- **`-race` earns its place.** The pool, counters and limiter are all touched
  from request goroutines, the health checker and the sweeper at once; the race
  detector is what makes that safe to claim rather than hope.
- **Health checks are their own failure mode.** My first demo run showed every
  backend failing its initial check because the throwaway servers were still
  starting. Recovery in the next interval is exactly the behaviour you want,
  but it is worth knowing that a fresh balancer starts pessimistic.

## Limits and next steps

- HTTP only (no TLS termination, no HTTP/2 or gRPC handling).
- No buffering, so 5xx responses are not retried - only transport failures are.
- Health state is in memory: two balancer instances do not share it.
- No connection draining for in-flight requests beyond the shutdown timeout.
- Next steps: circuit breaker per backend, consistent hashing for cache-friendly
  routing, a Prometheus metrics endpoint, and WebSocket/SSE streaming tests.

## AI assistance

Built with an AI pair programmer (Instinct) writing code, tests and this README
alongside me. The design decisions, the debugging (the cooldown bug above came
out of writing the expiry test) and running the suite, the race detector and the
live demo were done in the same sessions. Treat it as AI-assisted work, not
purely hand-written code.
