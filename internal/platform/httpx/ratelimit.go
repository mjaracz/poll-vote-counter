package httpx

import (
	"net"
	"net/http"
	"sync"
	"time"
)

type rateEntry struct {
	windowStart time.Time
	count       int
}

type RateLimiter struct {
	mu     sync.Mutex
	limit  int
	window time.Duration
	items  map[string]rateEntry
}

func NewRateLimiter(limit int, window time.Duration) *RateLimiter {
	return &RateLimiter{
		limit:  limit,
		window: window,
		items:  make(map[string]rateEntry),
	}
}

func (r *RateLimiter) Middleware(next http.Handler) http.Handler {
	if r.limit <= 0 {
		return next
	}

	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		ip := clientIP(req)
		now := time.Now().UTC()

		r.mu.Lock()
		entry := r.items[ip]
		if now.Sub(entry.windowStart) >= r.window {
			entry = rateEntry{windowStart: now}
		}
		entry.count++
		r.items[ip] = entry
		allowed := entry.count <= r.limit
		r.mu.Unlock()

		if !allowed {
			WriteError(w, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}
		next.ServeHTTP(w, req)
	})
}

func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}
