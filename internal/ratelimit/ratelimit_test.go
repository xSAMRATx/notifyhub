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
		if ok, _ := l.Allow("app-a"); !ok {
			t.Fatalf("request %d should pass", i+1)
		}
	}
	if ok, wait := l.Allow("app-a"); ok || wait <= 0 {
		t.Fatal("4th request should be rate limited with a retry wait")
	}
	if ok, _ := l.Allow("app-b"); !ok {
		t.Fatal("other caller must not be affected")
	}
	now = now.Add(time.Minute) // full refill
	if ok, _ := l.Allow("app-a"); !ok {
		t.Fatal("bucket should refill after a minute")
	}
}
