package tailsample

import (
	"testing"
	"time"

	"github.com/harsha-moparthy/tailpipe/internal/money"
	"github.com/harsha-moparthy/tailpipe/internal/otlp"
)

type sink struct {
	decisions []Decision
	spans     map[string]int
}

func newSink() *sink { return &sink{spans: map[string]int{}} }

func (s *sink) emit(d Decision, spans []*Span) {
	s.decisions = append(s.decisions, d)
	if d.Keep {
		s.spans[d.Trace.String()] += len(spans)
	}
}

func cfg() Config {
	return Config{
		DecisionWait:      50 * time.Millisecond,
		KeepHashThreshold: 0, // p=0: only must-keep classes survive
		CostThreshold:     money.Pico(1000),
		SlowThreshold:     time.Second,
		MaxTraces:         1000,
		MaxBytes:          1 << 20,
	}
}

func mkSpan(traceByte byte, spanByte byte) *Span {
	sp := &otlp.Span{StartTimeUnixNano: 0, EndTimeUnixNano: 1000}
	sp.TraceID[0] = traceByte
	sp.SpanID[0] = spanByte
	return &Span{Tenant: "t", Span: sp, WireBytes: 100}
}

func decideAll(b *Buffer) { b.Sweep(time.Now().Add(time.Hour)) }

func TestErrorTraceAlwaysKept(t *testing.T) {
	s := newSink()
	b := New(cfg(), s.emit)
	sp := mkSpan(1, 1)
	sp.Span.Status = &otlp.Status{Code: otlp.StatusError}
	b.Add(time.Now(), sp)
	b.Add(time.Now(), mkSpan(1, 2))
	decideAll(b)
	if len(s.decisions) != 1 || !s.decisions[0].Keep || !s.decisions[0].Class.Has(ClassError) {
		t.Fatalf("decisions: %+v", s.decisions)
	}
	if s.decisions[0].Spans != 2 {
		t.Fatalf("kept trace must carry all its spans: %+v", s.decisions[0])
	}
}

func TestHighCostSlowFlaggedKept(t *testing.T) {
	s := newSink()
	b := New(cfg(), s.emit)
	// high cost
	hc := mkSpan(2, 1)
	hc.CostPico = 5000
	b.Add(time.Now(), hc)
	// slow: duration 2s >= 1s threshold
	sl := mkSpan(3, 1)
	sl.Span.StartTimeUnixNano = 0
	sl.Span.EndTimeUnixNano = otlp.Uint64(2 * time.Second)
	b.Add(time.Now(), sl)
	// flagged
	fl := mkSpan(4, 1)
	fl.ForceKeep = true
	b.Add(time.Now(), fl)
	// boring
	b.Add(time.Now(), mkSpan(5, 1))
	decideAll(b)
	got := map[byte]Decision{}
	for _, d := range s.decisions {
		got[d.Trace[0]] = d
	}
	if !got[2].Keep || !got[2].Class.Has(ClassHighCost) {
		t.Fatalf("high cost: %+v", got[2])
	}
	if !got[3].Keep || !got[3].Class.Has(ClassSlow) {
		t.Fatalf("slow: %+v", got[3])
	}
	if !got[4].Keep || !got[4].Class.Has(ClassFlagged) {
		t.Fatalf("flagged: %+v", got[4])
	}
	if got[5].Keep {
		t.Fatalf("boring trace kept at p=0: %+v", got[5])
	}
}

// The probabilistic decision must be a deterministic function of the trace
// ID: the same trace redelivered must get the same verdict, and the keep
// rate must land near p.
func TestDeterministicProbability(t *testing.T) {
	c := cfg()
	c.KeepHashThreshold = ProbToThreshold(0.10)
	kept := 0
	const n = 20000
	for i := 0; i < n; i++ {
		var id otlp.TraceID
		id[0], id[1], id[2] = byte(i), byte(i>>8), byte(i>>16)
		first := hashTrace(id) < c.KeepHashThreshold
		second := hashTrace(id) < c.KeepHashThreshold
		if first != second {
			t.Fatal("non-deterministic")
		}
		if first {
			kept++
		}
	}
	rate := float64(kept) / n
	if rate < 0.08 || rate > 0.12 {
		t.Fatalf("keep rate %.4f far from 0.10", rate)
	}
}

func TestLateSpanAppendsToKeptTrace(t *testing.T) {
	s := newSink()
	b := New(cfg(), s.emit)
	sp := mkSpan(6, 1)
	sp.Span.Status = &otlp.Status{Code: otlp.StatusError}
	b.Add(time.Now(), sp)
	decideAll(b)
	b.Add(time.Now(), mkSpan(6, 9)) // late arrival, trace already kept
	if got := s.spans[sp.Span.TraceID.String()]; got != 2 {
		t.Fatalf("late span not appended: %d spans stored", got)
	}
	last := s.decisions[len(s.decisions)-1]
	if !last.Late || !last.Keep {
		t.Fatalf("late append not flagged: %+v", last)
	}
}

// A late ERROR span after a drop decision must salvage the trace: partial
// data beats losing the one trace someone will page through tomorrow.
func TestLateErrorSalvagesDroppedTrace(t *testing.T) {
	s := newSink()
	b := New(cfg(), s.emit)
	b.Add(time.Now(), mkSpan(7, 1)) // boring
	decideAll(b)                    // dropped (p=0)
	late := mkSpan(7, 2)
	late.Span.Status = &otlp.Status{Code: otlp.StatusError}
	b.Add(time.Now(), late)
	last := s.decisions[len(s.decisions)-1]
	if !last.Salvaged || !last.Keep || !last.Class.Has(ClassError) {
		t.Fatalf("late error must salvage: %+v", last)
	}
	// And a SECOND late span for the now-salvaged trace appends normally.
	b.Add(time.Now(), mkSpan(7, 3))
	if got := s.spans[late.Span.TraceID.String()]; got != 2 {
		t.Fatalf("post-salvage span count %d", got)
	}
}

func TestDuplicateSpanInBufferIgnored(t *testing.T) {
	s := newSink()
	b := New(cfg(), s.emit)
	sp := mkSpan(8, 1)
	sp.Span.Status = &otlp.Status{Code: otlp.StatusError}
	b.Add(time.Now(), sp)
	b.Add(time.Now(), mkSpan(8, 1)) // same span ID redelivered
	decideAll(b)
	if got := s.spans[sp.Span.TraceID.String()]; got != 1 {
		t.Fatalf("duplicate stored: %d spans", got)
	}
	if b.Stats().DupSpans != 1 {
		t.Fatalf("dup not counted: %+v", b.Stats())
	}
}

// Overflow must decide the OLDEST traces early and count it, never grow
// without bound and never lose the spans that already arrived.
func TestOverflowForcesEarlyDecisions(t *testing.T) {
	s := newSink()
	c := cfg()
	c.MaxTraces = 10
	b := New(c, s.emit)
	now := time.Now()
	for i := 0; i < 25; i++ {
		sp := mkSpan(byte(100+i), 1)
		sp.Span.Status = &otlp.Status{Code: otlp.StatusError}
		b.Add(now, sp)
	}
	st := b.Stats()
	if st.Buffered > 10 {
		t.Fatalf("buffer exceeded bound: %d", st.Buffered)
	}
	if st.EarlyDecisions == 0 {
		t.Fatal("early decisions not counted")
	}
	// Every early-decided error trace must still have been kept.
	for _, d := range s.decisions {
		if !d.Keep {
			t.Fatalf("early decision dropped an error trace: %+v", d)
		}
	}
}

func TestByteBound(t *testing.T) {
	s := newSink()
	c := cfg()
	c.MaxBytes = 500 // 5 spans of 100 wire bytes
	b := New(c, s.emit)
	now := time.Now()
	for i := 0; i < 20; i++ {
		b.Add(now, mkSpan(byte(200+i), 1))
	}
	if st := b.Stats(); st.BufferedBytes > 500 {
		t.Fatalf("byte bound exceeded: %d", st.BufferedBytes)
	}
}

func TestDrainDecidesEverything(t *testing.T) {
	s := newSink()
	b := New(cfg(), s.emit)
	for i := 0; i < 7; i++ {
		b.Add(time.Now(), mkSpan(byte(50+i), 1))
	}
	b.Drain()
	if len(s.decisions) != 7 {
		t.Fatalf("drain decided %d of 7", len(s.decisions))
	}
	if b.Stats().Buffered != 0 {
		t.Fatal("drain left traces buffered")
	}
}
