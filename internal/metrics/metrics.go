// Package metrics keeps simple counters and renders them in the
// Prometheus text format, so /metrics works with zero dependencies.
package metrics

import (
	"fmt"
	"io"
	"sort"
	"sync"
)

// Counter names, defined once so call sites cannot typo a new series.
const (
	RequestsTotal  = "notifyhub_requests_total"
	AuthFailures   = "notifyhub_auth_failures_total"
	RateLimited    = "notifyhub_rate_limited_total"
	CreatedTotal   = "notifyhub_created_total"
	DeliveredTotal = "notifyhub_delivered_total"
	FailedTotal    = "notifyhub_failed_total"
	RetriesTotal   = "notifyhub_retries_total"
)

type Metrics struct {
	mu       sync.Mutex
	counters map[string]uint64
}

func New() *Metrics {
	m := &Metrics{counters: map[string]uint64{}}
	// Pre-register so every series exists (at 0) from the first scrape.
	for _, name := range []string{RequestsTotal, AuthFailures, RateLimited,
		CreatedTotal, DeliveredTotal, FailedTotal, RetriesTotal} {
		m.counters[name] = 0
	}
	return m
}

func (m *Metrics) Inc(name string) {
	m.mu.Lock()
	m.counters[name]++
	m.mu.Unlock()
}

// Render writes counters plus caller-supplied gauges (e.g. pending count).
func (m *Metrics) Render(w io.Writer, gauges map[string]float64) {
	// Copy under the lock, write after releasing it: a slow scrape client
	// must not block Inc from request/worker goroutines.
	m.mu.Lock()
	counters := make(map[string]uint64, len(m.counters))
	for n, v := range m.counters {
		counters[n] = v
	}
	m.mu.Unlock()
	names := make([]string, 0, len(counters))
	for n := range counters {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		fmt.Fprintf(w, "# TYPE %s counter\n%s %d\n", n, n, counters[n])
	}

	gnames := make([]string, 0, len(gauges))
	for n := range gauges {
		gnames = append(gnames, n)
	}
	sort.Strings(gnames)
	for _, n := range gnames {
		fmt.Fprintf(w, "# TYPE %s gauge\n%s %v\n", n, n, gauges[n])
	}
}
