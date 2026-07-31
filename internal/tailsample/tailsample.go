// Package tailsample implements tail-based sampling: spans are buffered per
// trace until the trace's fate can be judged as a whole, then a policy
// decides keep or drop.
//
// The policy contract, in priority order:
//
//	error traces      -> always kept
//	high-cost traces  -> always kept (summed GenAI cost >= threshold)
//	slow traces       -> always kept (trace duration >= threshold)
//	flagged traces    -> always kept (sampling.priority > 0 on any span)
//	everything else   -> kept with probability p, decided by a deterministic
//	                     hash of the trace ID
//
// Determinism matters twice: a redelivered span (client retry) reaches the
// same decision, and the decision is reproducible after the fact, which is
// what lets the retention verifier treat the policy as a pure function and
// check it against ground truth.
//
// Two edges that naive tail samplers get wrong, both handled and both
// surfaced as counters rather than silently absorbed:
//
//   - Late spans. A span arriving after its trace was decided is appended if
//     the trace was kept. If the trace was dropped and the late span carries
//     a must-keep signal (error), the trace is SALVAGED: the late spans are
//     stored and flagged partial. The retention guarantee is stated honestly:
//     it is 100% only for traces whose spans arrive within the decision
//     window; salvage is the documented degradation outside it.
//
//   - Memory pressure. The buffer is bounded in traces and bytes. Overflow
//     forces the oldest traces to decide early with whatever spans arrived —
//     counted as early decisions, because an early decision can miss a
//     must-keep signal that was still in flight.
package tailsample

import (
	"time"

	"github.com/harsha-moparthy/tailpipe/internal/money"
	"github.com/harsha-moparthy/tailpipe/internal/otlp"
)

// Class is a bitset of must-keep reasons.
type Class uint8

// Must-keep reasons.
const (
	ClassError Class = 1 << iota
	ClassHighCost
	ClassSlow
	ClassFlagged
)

// Has reports whether c contains reason r.
func (c Class) Has(r Class) bool { return c&r != 0 }

// Strings renders the class for decision logs.
func (c Class) Strings() []string {
	var out []string
	if c.Has(ClassError) {
		out = append(out, "error")
	}
	if c.Has(ClassHighCost) {
		out = append(out, "high_cost")
	}
	if c.Has(ClassSlow) {
		out = append(out, "slow")
	}
	if c.Has(ClassFlagged) {
		out = append(out, "flagged")
	}
	return out
}

// Span is the buffered unit handed to the sampler by the pipeline.
type Span struct {
	Tenant    string
	Service   string
	Span      *otlp.Span
	WireBytes int
	CostPico  money.Pico
	ForceKeep bool
}

// Decision is the sampler's verdict on one trace.
type Decision struct {
	Trace     otlp.TraceID
	Tenant    string
	Keep      bool
	Class     Class
	Lucky     bool // kept by probability, not by class
	Spans     int
	WireBytes int
	Salvaged  bool // must-keep signal arrived after a drop decision
	Early     bool // decided before the window closed, under memory pressure
	Late      bool // append of spans that arrived after a keep decision
}

// Config bounds the sampler.
type Config struct {
	// DecisionWait is how long after a trace is first seen the decision is
	// taken. It must exceed the longest trace duration plus export delay for
	// the 100% retention guarantee to hold without salvage.
	DecisionWait time.Duration
	// KeepHashThreshold: a trace is probabilistically kept when
	// hash(traceID) < threshold. Use ProbToThreshold.
	KeepHashThreshold uint64
	CostThreshold     money.Pico
	SlowThreshold     time.Duration
	MaxTraces         int
	MaxBytes          int64
}

// ProbToThreshold converts a keep probability to the hash threshold.
func ProbToThreshold(p float64) uint64 {
	if p <= 0 {
		return 0
	}
	if p >= 1 {
		return ^uint64(0)
	}
	return uint64(p * float64(1<<63) * 2)
}

// fnv1a64 over the trace ID; deterministic probabilistic decisions.
func hashTrace(t otlp.TraceID) uint64 {
	const offset, prime = 14695981039346656037, 1099511628211
	h := uint64(offset)
	for _, b := range t {
		h ^= uint64(b)
		h *= prime
	}
	return h
}

type traceBuf struct {
	tenant    string
	spans     []*Span
	seen      map[otlp.SpanID]struct{}
	firstSeen time.Time
	wireBytes int
	cost      money.Pico
	class     Class
	forceKeep bool
	minStart  otlp.Uint64
	maxEnd    otlp.Uint64
	// queue bookkeeping
	next, prev *traceBuf
	id         otlp.TraceID
}

// Stats are the sampler's health counters.
type Stats struct {
	Buffered       int   `json:"buffered_traces"`
	BufferedBytes  int64 `json:"buffered_bytes"`
	Decided        int64 `json:"decided_traces"`
	Kept           int64 `json:"kept_traces"`
	Salvaged       int64 `json:"salvaged_traces"`
	EarlyDecisions int64 `json:"early_decisions"`
	LateSpansKept  int64 `json:"late_spans_appended"`
	LateSpansDrop  int64 `json:"late_spans_dropped"`
	DupSpans       int64 `json:"duplicate_spans_in_buffer"`
}

// Buffer is the tail-sampling engine. It is NOT internally synchronized: the
// pipeline owns it from a single goroutine (the sampler stage), which is both
// simpler and faster than locking per span. Emit is called synchronously.
type Buffer struct {
	cfg    Config
	emit   func(Decision, []*Span)
	traces map[otlp.TraceID]*traceBuf
	// intrusive FIFO by firstSeen; head is oldest.
	head, tail *traceBuf
	bytes      int64

	// decided remembers verdicts for late spans, two-generation rotated.
	decided     map[otlp.TraceID]bool
	decidedPrev map[otlp.TraceID]bool
	rotated     time.Time

	stats Stats
}

// New creates a buffer; emit receives every decision exactly once, plus
// follow-ups for late/salvaged spans (Decision.Salvaged or Spans-only).
func New(cfg Config, emit func(Decision, []*Span)) *Buffer {
	return &Buffer{
		cfg:         cfg,
		emit:        emit,
		traces:      make(map[otlp.TraceID]*traceBuf),
		decided:     make(map[otlp.TraceID]bool),
		decidedPrev: make(map[otlp.TraceID]bool),
		rotated:     time.Now(),
	}
}

func (b *Buffer) pushBack(tb *traceBuf) {
	tb.prev = b.tail
	if b.tail != nil {
		b.tail.next = tb
	}
	b.tail = tb
	if b.head == nil {
		b.head = tb
	}
}

func (b *Buffer) unlink(tb *traceBuf) {
	if tb.prev != nil {
		tb.prev.next = tb.next
	} else {
		b.head = tb.next
	}
	if tb.next != nil {
		tb.next.prev = tb.prev
	} else {
		b.tail = tb.prev
	}
	tb.next, tb.prev = nil, nil
}

func classify(tb *traceBuf, cfg Config) Class {
	c := tb.class
	if tb.cost >= cfg.CostThreshold && cfg.CostThreshold > 0 {
		c |= ClassHighCost
	}
	if tb.maxEnd > tb.minStart && cfg.SlowThreshold > 0 {
		if time.Duration(tb.maxEnd-tb.minStart) >= cfg.SlowThreshold {
			c |= ClassSlow
		}
	}
	if tb.forceKeep {
		c |= ClassFlagged
	}
	return c
}

// spanClass returns the class bits knowable from one span alone.
func spanClass(s *Span) Class {
	var c Class
	if s.Span.IsError() {
		c |= ClassError
	}
	if s.ForceKeep {
		c |= ClassFlagged
	}
	return c
}

// Add ingests one span at time now.
func (b *Buffer) Add(now time.Time, s *Span) {
	id := s.Span.TraceID
	if kept, done := b.wasDecided(id); done {
		if kept {
			b.stats.LateSpansKept++
			b.emit(Decision{Trace: id, Tenant: s.Tenant, Keep: true, Spans: 1,
				WireBytes: s.WireBytes, Late: true}, []*Span{s})
			return
		}
		// Dropped trace. A late must-keep signal salvages what remains.
		if c := spanClass(s); c != 0 {
			b.stats.Salvaged++
			b.rememberDecision(id, true)
			b.emit(Decision{Trace: id, Tenant: s.Tenant, Keep: true, Class: c,
				Spans: 1, WireBytes: s.WireBytes, Salvaged: true}, []*Span{s})
			return
		}
		b.stats.LateSpansDrop++
		return
	}

	tb := b.traces[id]
	if tb == nil {
		tb = &traceBuf{
			id:        id,
			tenant:    s.Tenant,
			seen:      make(map[otlp.SpanID]struct{}, 8),
			firstSeen: now,
			minStart:  s.Span.StartTimeUnixNano,
			maxEnd:    s.Span.EndTimeUnixNano,
		}
		b.traces[id] = tb
		b.pushBack(tb)
	}
	if _, dup := tb.seen[s.Span.SpanID]; dup {
		// Redelivered span (client retry). The accounting ledger already
		// refused to double-count it; the buffer refuses to double-store it.
		b.stats.DupSpans++
		return
	}
	tb.seen[s.Span.SpanID] = struct{}{}
	tb.spans = append(tb.spans, s)
	tb.wireBytes += s.WireBytes
	b.bytes += int64(s.WireBytes)
	// Overflow deliberately ignored: it needs a single trace costing more
	// than ~$9.2M in picodollars, and the failure mode is a saturated (still
	// high) cost that keeps the trace in the high-cost class anyway. The
	// billing path in internal/accounting does NOT ignore it.
	tb.cost, _ = money.Add(tb.cost, s.CostPico)
	tb.class |= spanClass(s)
	if s.ForceKeep {
		tb.forceKeep = true
	}
	if s.Span.StartTimeUnixNano < tb.minStart {
		tb.minStart = s.Span.StartTimeUnixNano
	}
	if s.Span.EndTimeUnixNano > tb.maxEnd {
		tb.maxEnd = s.Span.EndTimeUnixNano
	}

	// Bound memory: force-decide oldest traces first. Their windows close
	// early — counted, because it can cost retention (see package doc).
	for (b.cfg.MaxTraces > 0 && len(b.traces) > b.cfg.MaxTraces) ||
		(b.cfg.MaxBytes > 0 && b.bytes > b.cfg.MaxBytes) {
		oldest := b.head
		if oldest == nil || oldest == tb && len(b.traces) == 1 {
			break
		}
		b.decide(oldest, true)
	}
}

// Sweep decides every trace whose window has closed.
func (b *Buffer) Sweep(now time.Time) {
	for b.head != nil && now.Sub(b.head.firstSeen) >= b.cfg.DecisionWait {
		b.decide(b.head, false)
	}
	if now.Sub(b.rotated) >= 2*b.cfg.DecisionWait {
		b.decidedPrev = b.decided
		b.decided = make(map[otlp.TraceID]bool, len(b.decidedPrev))
		b.rotated = now
	}
}

// Drain force-decides everything buffered (shutdown / end of run).
func (b *Buffer) Drain() {
	for b.head != nil {
		b.decide(b.head, false)
	}
}

func (b *Buffer) decide(tb *traceBuf, early bool) {
	b.unlink(tb)
	delete(b.traces, tb.id)
	b.bytes -= int64(tb.wireBytes)

	class := classify(tb, b.cfg)
	keep := class != 0
	lucky := false
	if !keep {
		keep = hashTrace(tb.id) < b.cfg.KeepHashThreshold
		lucky = keep
	}
	b.rememberDecision(tb.id, keep)
	b.stats.Decided++
	if keep {
		b.stats.Kept++
	}
	if early {
		b.stats.EarlyDecisions++
	}
	d := Decision{
		Trace: tb.id, Tenant: tb.tenant, Keep: keep, Class: class, Lucky: lucky,
		Spans: len(tb.spans), WireBytes: tb.wireBytes, Early: early,
	}
	if keep {
		b.emit(d, tb.spans)
	} else {
		b.emit(d, nil)
	}
}

func (b *Buffer) rememberDecision(id otlp.TraceID, keep bool) {
	b.decided[id] = keep
}

func (b *Buffer) wasDecided(id otlp.TraceID) (kept, done bool) {
	if k, ok := b.decided[id]; ok {
		return k, true
	}
	if k, ok := b.decidedPrev[id]; ok {
		return k, true
	}
	return false, false
}

// Stats returns a copy of the counters plus live buffer occupancy.
func (b *Buffer) Stats() Stats {
	s := b.stats
	s.Buffered = len(b.traces)
	s.BufferedBytes = b.bytes
	return s
}
