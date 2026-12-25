// Package metrics keeps simple counters and renders them in the
// Prometheus text format, so /metrics works with zero dependencies.
package metrics

import (
	"fmt"
	"io"
	"sort"
	"sync"
)

type Metrics struct {
	mu       sync.Mutex
	counters map[string]uint64
}

func New() *Metrics { return &Metrics{counters: map[string]uint64{}} }

func (m *Metrics) Inc(name string) {
	m.mu.Lock()
	m.counters[name]++
	m.mu.Unlock()
}

// Render writes counters plus caller-supplied gauges (e.g. pending count).
func (m *Metrics) Render(w io.Writer, gauges map[string]float64) {
	m.mu.Lock()
	names := make([]string, 0, len(m.counters))
	for n := range m.counters {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		fmt.Fprintf(w, "# TYPE %s counter\n%s %d\n", n, n, m.counters[n])
	}
	m.mu.Unlock()

	gnames := make([]string, 0, len(gauges))
	for n := range gauges {
		gnames = append(gnames, n)
	}
	sort.Strings(gnames)
	for _, n := range gnames {
		fmt.Fprintf(w, "# TYPE %s gauge\n%s %v\n", n, n, gauges[n])
	}
}
