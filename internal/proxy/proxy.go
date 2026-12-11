// Package proxy is the HTTP front door: rate limit, pick a backend, forward,
// and fail over to the next backend when the connection itself fails.
//
// Two kinds of failure are handled differently on purpose:
//
//   - A transport error (connection refused, timeout) happens before anything
//     is written to the client, so the request can be retried on another
//     backend. The ReverseProxy ErrorHandler records the error and writes
//     nothing, which is what keeps the retry possible.
//   - A 5xx from a healthy-looking backend is already written to the client.
//     Retrying would mean buffering every response, so instead the backend is
//     charged a failure: three in a row and the pool takes it out of rotation
//     and the next request goes elsewhere.
package proxy

import (
	"context"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"strings"
	"sync"

	"gobalancer/internal/pool"
	"gobalancer/internal/ratelimit"
)

// Options configures the handler.
type Options struct {
	MaxRetries  int
	RateLimiter *ratelimit.Limiter
	Transport   http.RoundTripper
	Logger      *log.Logger
}

type ctxKey struct{}

// attempt carries what happened on one try so the retry loop can decide.
type attempt struct {
	transportErr error
	status       int
}

func attemptFrom(ctx context.Context) *attempt {
	if a, ok := ctx.Value(ctxKey{}).(*attempt); ok {
		return a
	}
	return nil
}

// Handler is the reverse proxy HTTP handler.
type Handler struct {
	pool    *pool.Pool
	opts    Options
	mu      sync.Mutex
	proxies map[string]*httputil.ReverseProxy
}

// New builds a handler for the pool.
func New(p *pool.Pool, opts Options) *Handler {
	if opts.Transport == nil {
		opts.Transport = http.DefaultTransport
	}
	if opts.Logger == nil {
		opts.Logger = log.New(log.Writer(), "", log.LstdFlags)
	}
	return &Handler{pool: p, opts: opts, proxies: make(map[string]*httputil.ReverseProxy)}
}

// ServeHTTP implements http.Handler.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.opts.RateLimiter != nil && !h.opts.RateLimiter.Allow(clientIP(r)) {
		w.Header().Set("Retry-After", "1")
		http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
		return
	}

	tried := make(map[string]struct{}, h.opts.MaxRetries+1)
	attempts := h.opts.MaxRetries + 1
	var lastErr error

	for i := 0; i < attempts; i++ {
		backend, err := h.pool.Pick(tried)
		if err != nil {
			break
		}
		tried[backend.String()] = struct{}{}

		backend.Acquire()
		att := &attempt{}
		req := r.WithContext(context.WithValue(r.Context(), ctxKey{}, att))
		h.proxyFor(backend).ServeHTTP(w, req)
		backend.Release()

		if att.transportErr != nil {
			lastErr = att.transportErr
			h.pool.RecordFailure(backend)
			h.opts.Logger.Printf("backend %s failed: %v", backend, att.transportErr)
			continue
		}
		if att.status >= 500 {
			h.pool.RecordFailure(backend)
			h.opts.Logger.Printf("backend %s returned %d", backend, att.status)
			return
		}
		backend.RecordSuccess()
		return
	}

	if lastErr != nil {
		http.Error(w, "all backends failed: "+lastErr.Error(), http.StatusBadGateway)
		return
	}
	http.Error(w, "no healthy backends available", http.StatusServiceUnavailable)
}

// proxyFor returns the cached reverse proxy for a backend.
func (h *Handler) proxyFor(b *pool.Backend) *httputil.ReverseProxy {
	h.mu.Lock()
	defer h.mu.Unlock()

	if rp, ok := h.proxies[b.String()]; ok {
		return rp
	}

	rp := &httputil.ReverseProxy{
		Transport: h.opts.Transport,
		Director: func(req *http.Request) {
			req.URL.Scheme = b.URL.Scheme
			req.URL.Host = b.URL.Host
			req.Host = b.URL.Host
			req.Header.Set("X-Forwarded-Host", req.Host)
			req.Header.Set("X-Forwarded-Proto", "http")
		},
		ErrorHandler: func(w http.ResponseWriter, req *http.Request, err error) {
			// Deliberately writes nothing: the retry loop decides the
			// final response once every attempt is used up.
			if att := attemptFrom(req.Context()); att != nil {
				att.transportErr = err
			}
		},
		ModifyResponse: func(resp *http.Response) error {
			if att := attemptFrom(resp.Request.Context()); att != nil {
				att.status = resp.StatusCode
			}
			return nil
		},
	}
	h.proxies[b.String()] = rp
	return rp
}

// clientIP is the key for rate limiting: the first X-Forwarded-For hop when
// the balancer sits behind another proxy, otherwise the socket address.
func clientIP(r *http.Request) string {
	if forwarded := r.Header.Get("X-Forwarded-For"); forwarded != "" {
		if first, _, found := strings.Cut(forwarded, ","); found {
			return strings.TrimSpace(first)
		}
		return strings.TrimSpace(forwarded)
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}
