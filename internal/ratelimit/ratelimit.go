// Package ratelimit is a per-key token bucket: bursts up to the limit,
// then a steady refill. Simple, fair, and good enough for one instance;
// swap for a Redis-backed limiter when running many replicas.
package ratelimit

import (
	"sync"
	"time"
)

type Limiter struct {
	mu      sync.Mutex
	buckets map[string]*bucket
	limit   float64 // tokens per minute, also the burst size
	now     func() time.Time
}

type bucket struct {
	tokens float64
	last   time.Time
}

func New(perMinute int) *Limiter {
	return &Limiter{buckets: map[string]*bucket{}, limit: float64(perMinute), now: time.Now}
}

// Allow consumes one token for key, reporting whether the request may pass.
func (l *Limiter) Allow(key string) bool {
	if l.limit <= 0 {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	b, ok := l.buckets[key]
	if !ok {
		b = &bucket{tokens: l.limit, last: now}
		l.buckets[key] = b
	}
	b.tokens += now.Sub(b.last).Minutes() * l.limit
	if b.tokens > l.limit {
		b.tokens = l.limit
	}
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}
