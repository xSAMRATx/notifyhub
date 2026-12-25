package ratelimit

import (
	"testing"
	"time"
)

// Workflow: burst up to the limit, then blocked, then refill over time.
// Each caller has an independent bucket.
func TestTokenBucket(t *testing.T) {
	l := New(3)
	now := time.Now()
	l.now = func() time.Time { return now }

	for i := 0; i < 3; i++ {
		if !l.Allow("app-a") {
			t.Fatalf("request %d should pass", i+1)
		}
	}
	if l.Allow("app-a") {
		t.Fatal("4th request should be rate limited")
	}
	if !l.Allow("app-b") {
		t.Fatal("other caller must not be affected")
	}
	now = now.Add(time.Minute) // full refill
	if !l.Allow("app-a") {
		t.Fatal("bucket should refill after a minute")
	}
}
