// Package metrics is a minimal Prometheus text-exposition registry: counters,
// gauges, and fixed-bucket histograms. Stdlib only, for the same reason as
// the rest of the project (see go.mod); the exposition format is a stable,
// tiny grammar and the subset a collector needs is small enough to own.
package metrics

import (
	"fmt"
	"io"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
)

// Counter is a monotonically increasing int64.
type Counter struct{ v atomic.Int64 }

// Add increments by n.
func (c *Counter) Add(n int64) { c.v.Add(n) }

// Inc increments by one.
func (c *Counter) Inc() { c.v.Add(1) }

// Value returns the current count.
func (c *Counter) Value() int64 { return c.v.Load() }

// Gauge is a settable int64.
type Gauge struct{ v atomic.Int64 }

// Set stores n.
func (g *Gauge) Set(n int64) { g.v.Store(n) }

// Value returns the current value.
func (g *Gauge) Value() int64 { return g.v.Load() }

// Histogram is a fixed-bucket histogram of microsecond latencies.
type Histogram struct {
	bounds []float64 // upper bounds, in seconds
	counts []atomic.Int64
	sum    atomic.Int64 // nanoseconds
	total  atomic.Int64
}

// NewHistogram creates a histogram with the given upper bounds (seconds).
func NewHistogram(boundsSec ...float64) *Histogram {
	return &Histogram{bounds: boundsSec, counts: make([]atomic.Int64, len(boundsSec)+1)}
}

// ObserveNanos records one observation in nanoseconds.
func (h *Histogram) ObserveNanos(ns int64) {
	sec := float64(ns) / 1e9
	i := sort.SearchFloat64s(h.bounds, sec)
	h.counts[i].Add(1)
	h.sum.Add(ns)
	h.total.Add(1)
}

// Registry holds named metrics.
type Registry struct {
	mu     sync.Mutex
	names  []string
	counts map[string]*Counter
	gauges map[string]*Gauge
	hists  map[string]*Histogram
}

// NewRegistry creates an empty registry.
func NewRegistry() *Registry {
	return &Registry{
		counts: make(map[string]*Counter),
		gauges: make(map[string]*Gauge),
		hists:  make(map[string]*Histogram),
	}
}

// Counter returns (registering if needed) the named counter.
func (r *Registry) Counter(name string) *Counter {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c, ok := r.counts[name]; ok {
		return c
	}
	c := &Counter{}
	r.counts[name] = c
	r.names = append(r.names, name)
	return c
}

// Gauge returns (registering if needed) the named gauge.
func (r *Registry) Gauge(name string) *Gauge {
	r.mu.Lock()
	defer r.mu.Unlock()
	if g, ok := r.gauges[name]; ok {
		return g
	}
	g := &Gauge{}
	r.gauges[name] = g
	r.names = append(r.names, name)
	return g
}

// Histogram returns (registering if needed) the named histogram.
func (r *Registry) Histogram(name string, boundsSec ...float64) *Histogram {
	r.mu.Lock()
	defer r.mu.Unlock()
	if h, ok := r.hists[name]; ok {
		return h
	}
	h := NewHistogram(boundsSec...)
	r.hists[name] = h
	r.names = append(r.names, name)
	return h
}

// Write emits the text exposition format.
func (r *Registry) Write(w io.Writer) {
	r.mu.Lock()
	names := append([]string(nil), r.names...)
	r.mu.Unlock()
	sort.Strings(names)
	for _, n := range names {
		r.mu.Lock()
		c, isC := r.counts[n]
		g, isG := r.gauges[n]
		h, isH := r.hists[n]
		r.mu.Unlock()
		switch {
		case isC:
			fmt.Fprintf(w, "# TYPE %s counter\n%s %d\n", n, n, c.Value())
		case isG:
			fmt.Fprintf(w, "# TYPE %s gauge\n%s %d\n", n, n, g.Value())
		case isH:
			fmt.Fprintf(w, "# TYPE %s histogram\n", n)
			var cum int64
			for i, b := range h.bounds {
				cum += h.counts[i].Load()
				fmt.Fprintf(w, "%s_bucket{le=%q} %d\n", n, strconv.FormatFloat(b, 'g', -1, 64), cum)
			}
			cum += h.counts[len(h.bounds)].Load()
			fmt.Fprintf(w, "%s_bucket{le=\"+Inf\"} %d\n", n, cum)
			fmt.Fprintf(w, "%s_sum %g\n", n, float64(h.sum.Load())/1e9)
			fmt.Fprintf(w, "%s_count %d\n", n, h.total.Load())
		}
	}
}
