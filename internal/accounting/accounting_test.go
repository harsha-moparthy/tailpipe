package accounting

import (
	"sync"
	"testing"
	"time"

	"github.com/harsha-moparthy/tailpipe/internal/otlp"
	"github.com/harsha-moparthy/tailpipe/internal/pricing"
	"github.com/harsha-moparthy/tailpipe/internal/semconv"
)

func table(t *testing.T) *pricing.Table {
	t.Helper()
	tab, err := pricing.Load(map[string]pricing.ModelPriceConfig{
		"m1": {InputPerMTok: "1.00", OutputPerMTok: "2.00"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return tab
}

func span(traceByte, spanByte byte) *otlp.Span {
	sp := &otlp.Span{}
	sp.TraceID[0] = traceByte
	sp.SpanID[0] = spanByte
	return sp
}

// The claim under test: exactly-once accounting over at-least-once delivery.
// Hammer the same spans from many goroutines (a worst-case redelivery storm)
// and demand the totals count each span exactly once. Run with -race.
func TestConcurrentDuplicatesCountOnce(t *testing.T) {
	l := New(table(t), time.Hour)
	const spans, deliveries = 200, 50
	var wg sync.WaitGroup
	for d := 0; d < deliveries; d++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < spans; i++ {
				sp := span(byte(i), byte(i))
				g := semconv.GenAI{IsGenAI: true, Model: "m1", InputTokens: 10, OutputTokens: 5}
				if _, _, err := l.Record("acme", sp, g); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	s := l.Snapshot()
	tot := s.ByTenant["acme"]
	if tot.Spans != spans {
		t.Fatalf("spans accounted %d, want %d", tot.Spans, spans)
	}
	if tot.InputTokens != spans*10 || tot.OutputTokens != spans*5 {
		t.Fatalf("tokens %d/%d", tot.InputTokens, tot.OutputTokens)
	}
	// 10 tok * 1$/M + 5 tok * 2$/M = 10*1e6 + 5*2e6 pico
	wantCost := int64(spans) * (10*1_000_000 + 5*2_000_000)
	if int64(tot.CostPico) != wantCost {
		t.Fatalf("cost %d, want %d", tot.CostPico, wantCost)
	}
	if s.DuplicateSpans != spans*(deliveries-1) {
		t.Fatalf("dupes %d, want %d", s.DuplicateSpans, spans*(deliveries-1))
	}
}

func TestUnpricedModelSurfaced(t *testing.T) {
	l := New(table(t), time.Hour)
	g := semconv.GenAI{IsGenAI: true, Model: "mystery", InputTokens: 100, OutputTokens: 100}
	if _, _, err := l.Record("acme", span(1, 1), g); err != nil {
		t.Fatal(err)
	}
	s := l.Snapshot()
	if s.UnpricedSpans != 1 {
		t.Fatalf("unpriced %d", s.UnpricedSpans)
	}
	if s.ByTenant["acme"].CostPico != 0 {
		t.Fatal("unpriced spans must cost zero, not an invented price")
	}
	if s.ByTenant["acme"].InputTokens != 100 {
		t.Fatal("unpriced usage must still be counted")
	}
}

// A duplicate arriving within the rotation window is absorbed even after one
// rotation (two-generation check).
func TestDedupeSurvivesOneRotation(t *testing.T) {
	l := New(table(t), 30*time.Millisecond)
	g := semconv.GenAI{IsGenAI: true, Model: "m1", InputTokens: 1, OutputTokens: 1}
	l.Record("a", span(1, 1), g)
	time.Sleep(40 * time.Millisecond)
	l.Record("a", span(2, 2), g) // triggers rotation
	fresh, _, _ := l.Record("a", span(1, 1), g)
	if fresh {
		t.Fatal("duplicate within one rotation must be caught by the prev generation")
	}
}
