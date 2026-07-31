// Package accounting maintains per-tenant AI spend, computed at ingest from
// every span — before, and independently of, the sampling decision.
//
// The two commitments that make the spend dashboards reconcile exactly
// against source-of-truth logs:
//
//  1. Accounting happens BEFORE sampling. A pipeline that computes spend from
//     stored traces under 90% tail-drop under-reports spend by roughly 90%
//     for the boring (cheap, fast, successful) majority — which is most of
//     the bill. Here every accepted span is accounted whether or not its
//     trace is kept.
//
//  2. Accounting is exactly-once over at-least-once delivery. OTLP clients
//     retry on 429/timeout, so the same span legitimately arrives more than
//     once. Spend is deduplicated by (trace ID, span ID); a retry is counted
//     as a duplicate, never as revenue.
//
// The dedupe set is bounded by two-generation rotation: entries live at
// least one full rotation period and at most two. The period must exceed the
// client retry horizon — a retry arriving after both generations have
// rotated away would double-count. That bound is a documented deployment
// parameter, not a hidden failure mode.
package accounting

import (
	"sort"
	"sync"
	"time"

	"github.com/harsha-moparthy/tailpipe/internal/money"
	"github.com/harsha-moparthy/tailpipe/internal/otlp"
	"github.com/harsha-moparthy/tailpipe/internal/pricing"
	"github.com/harsha-moparthy/tailpipe/internal/semconv"
)

type spanKey [24]byte

func keyOf(t otlp.TraceID, s otlp.SpanID) spanKey {
	var k spanKey
	copy(k[:16], t[:])
	copy(k[16:], s[:])
	return k
}

// Totals is one aggregation cell.
type Totals struct {
	Spans        int64      `json:"spans"`
	InputTokens  int64      `json:"input_tokens"`
	OutputTokens int64      `json:"output_tokens"`
	CostPico     money.Pico `json:"cost_picodollars"`
	CostUSD      string     `json:"cost_usd"`
}

// TenantModel identifies one (tenant, model) spend cell.
type TenantModel struct {
	Tenant string `json:"tenant"`
	Model  string `json:"model"`
}

// Snapshot is the queryable spend state.
type Snapshot struct {
	ByTenant map[string]Totals `json:"by_tenant"`
	Cells    []Cell            `json:"cells"`
	// DuplicateSpans is how many at-least-once redeliveries were absorbed.
	DuplicateSpans int64 `json:"duplicate_spans"`
	// UnpricedSpans carried GenAI usage for a model with no configured
	// price; their tokens are counted, their cost is zero, and they are
	// surfaced here instead of being silently absorbed.
	UnpricedSpans int64 `json:"unpriced_spans"`
	AccountedGen  int64 `json:"genai_spans_accounted"`
}

// Cell is one (tenant, model) row.
type Cell struct {
	TenantModel
	Totals
}

// Ledger is the concurrent spend accumulator.
type Ledger struct {
	prices *pricing.Table

	mu       sync.Mutex
	cur      map[spanKey]struct{}
	prev     map[spanKey]struct{}
	rotated  time.Time
	rotEvery time.Duration

	cells    map[TenantModel]*Totals
	tenants  map[string]*Totals
	dupes    int64
	unpriced int64
	genai    int64
}

// New creates a ledger. rotEvery bounds dedupe memory; it must exceed the
// longest client retry horizon (see package doc).
func New(prices *pricing.Table, rotEvery time.Duration) *Ledger {
	return &Ledger{
		prices:   prices,
		cur:      make(map[spanKey]struct{}),
		prev:     make(map[spanKey]struct{}),
		rotated:  time.Now(),
		rotEvery: rotEvery,
		cells:    make(map[TenantModel]*Totals),
		tenants:  make(map[string]*Totals),
	}
}

// QuarantineTenant is where spans without tenant identity are attributed.
const QuarantineTenant = "(unattributed)"

// Record accounts one span. It returns fresh=false if the span was a
// duplicate, and the exact cost it attributed (also what the tail sampler
// uses for the high-cost class, so sampling and billing agree on what
// "expensive" means). Non-GenAI spans are deduped (their trace-buffer copy
// matters) but add no spend.
func (l *Ledger) Record(tenant string, sp *otlp.Span, g semconv.GenAI) (fresh bool, cost money.Pico, err error) {
	if tenant == "" {
		tenant = QuarantineTenant
	}
	k := keyOf(sp.TraceID, sp.SpanID)

	l.mu.Lock()
	defer l.mu.Unlock()

	if _, ok := l.cur[k]; ok {
		l.dupes++
		return false, 0, nil
	}
	if _, ok := l.prev[k]; ok {
		l.dupes++
		return false, 0, nil
	}
	if time.Since(l.rotated) >= l.rotEvery {
		l.prev = l.cur
		l.cur = make(map[spanKey]struct{}, len(l.prev))
		l.rotated = time.Now()
	}
	l.cur[k] = struct{}{}

	if !g.IsGenAI {
		return true, 0, nil
	}
	cost, priced, err := l.prices.Cost(g.Model, g.InputTokens, g.OutputTokens)
	if err != nil {
		return true, 0, err
	}
	if !priced {
		l.unpriced++
	}
	l.genai++
	cell := l.cells[TenantModel{tenant, g.Model}]
	if cell == nil {
		cell = &Totals{}
		l.cells[TenantModel{tenant, g.Model}] = cell
	}
	tt := l.tenants[tenant]
	if tt == nil {
		tt = &Totals{}
		l.tenants[tenant] = tt
	}
	for _, t := range [2]*Totals{cell, tt} {
		t.Spans++
		t.InputTokens += g.InputTokens
		t.OutputTokens += g.OutputTokens
		t.CostPico, err = money.Add(t.CostPico, cost)
		if err != nil {
			return true, 0, err
		}
	}
	return true, cost, nil
}

// Snapshot returns a copy of the current state, sorted for stable output.
func (l *Ledger) Snapshot() Snapshot {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := Snapshot{
		ByTenant:       make(map[string]Totals, len(l.tenants)),
		DuplicateSpans: l.dupes,
		UnpricedSpans:  l.unpriced,
		AccountedGen:   l.genai,
	}
	for t, v := range l.tenants {
		c := *v
		c.CostUSD = c.CostPico.String()
		s.ByTenant[t] = c
	}
	for tm, v := range l.cells {
		c := *v
		c.CostUSD = c.CostPico.String()
		s.Cells = append(s.Cells, Cell{TenantModel: tm, Totals: c})
	}
	sort.Slice(s.Cells, func(i, j int) bool {
		if s.Cells[i].Tenant != s.Cells[j].Tenant {
			return s.Cells[i].Tenant < s.Cells[j].Tenant
		}
		return s.Cells[i].Model < s.Cells[j].Model
	})
	return s
}
