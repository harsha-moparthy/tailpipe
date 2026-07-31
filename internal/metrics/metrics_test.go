package metrics

import (
	"strings"
	"testing"
)

func TestExposition(t *testing.T) {
	r := NewRegistry()
	r.Counter("reqs").Add(3)
	r.Gauge("depth").Set(7)
	h := r.Histogram("lat_seconds", 0.001, 0.01)
	h.ObserveNanos(500_000)    // 0.5ms -> first bucket
	h.ObserveNanos(5_000_000)  // 5ms -> second bucket
	h.ObserveNanos(50_000_000) // 50ms -> +Inf

	var b strings.Builder
	r.Write(&b)
	out := b.String()
	for _, want := range []string{
		"# TYPE reqs counter", "reqs 3",
		"# TYPE depth gauge", "depth 7",
		`lat_seconds_bucket{le="0.001"} 1`,
		`lat_seconds_bucket{le="0.01"} 2`,
		`lat_seconds_bucket{le="+Inf"} 3`,
		"lat_seconds_count 3",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in:\n%s", want, out)
		}
	}
}
