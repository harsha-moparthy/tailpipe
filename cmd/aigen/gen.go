package main

import (
	"bufio"
	"encoding/json"
	"io"
	"math/rand/v2"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/harsha-moparthy/tailpipe/internal/money"
	"github.com/harsha-moparthy/tailpipe/internal/otlp"
	"github.com/harsha-moparthy/tailpipe/internal/payload"
	"github.com/harsha-moparthy/tailpipe/internal/pipeline"
	"github.com/harsha-moparthy/tailpipe/internal/pricing"
	"github.com/harsha-moparthy/tailpipe/internal/semconv"
)

// generator builds synthetic traces with exact ground truth.
type generator struct {
	cfg         *pipeline.Config
	prices      *pricing.Table
	models      []string
	costTh      money.Pico
	slowTh      time.Duration
	mix         mix
	tenants     int
	payloadMean int

	mu     sync.Mutex
	cells  map[cellKey]*ExpectCell
	byTen  map[string]*Total
	genai  int64
	traces int64
}

type cellKey struct{ tenant, model string }

// genTrace is one generated trace plus its truth.
type genTrace struct {
	resource otlp.Attrs
	spans    []*otlp.Span
	truth    TruthLine
}

func tenantName(i int) string { return "tenant-" + pad3(i) }

func pad3(i int) string {
	s := "00" + itoa(i)
	return s[len(s)-3:]
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b [8]byte
	n := len(b)
	for i > 0 {
		n--
		b[n] = byte('0' + i%10)
		i /= 10
	}
	return string(b[n:])
}

var services = []struct {
	name    string
	feature string
}{
	{"chat-api", "chat"},
	{"rag-pipeline", "search-answers"},
	{"agent-loop", "workflow-agent"},
}

func strv(s string) otlp.AnyValue { return otlp.AnyValue{StringValue: &s} }
func intv(n int64) otlp.AnyValue  { i := otlp.Int64(n); return otlp.AnyValue{IntValue: &i} }
func attr(k string, v otlp.AnyValue) otlp.KeyValue {
	return otlp.KeyValue{Key: k, Value: v}
}

func randID16(rng *rand.Rand) otlp.TraceID {
	var t otlp.TraceID
	u1, u2 := rng.Uint64(), rng.Uint64()
	for i := 0; i < 8; i++ {
		t[i] = byte(u1 >> (8 * i))
		t[8+i] = byte(u2 >> (8 * i))
	}
	return t
}

func randID8(rng *rand.Rand) otlp.SpanID {
	var s otlp.SpanID
	u := rng.Uint64()
	for i := 0; i < 8; i++ {
		s[i] = byte(u >> (8 * i))
	}
	if s.IsZero() {
		s[0] = 1
	}
	return s
}

// filler builds a payload of roughly n bytes with a planted canary. The
// canary is placed strictly AFTER minOff bytes — the tenant's truncation
// limit — so a surviving canary from a truncate tenant is a real policy
// breach, not a canary that legitimately sat inside the kept prefix.
func filler(rng *rand.Rand, n, minOff int, canary string) string {
	head := (n * 7) / 10
	if head <= minOff {
		head = minOff + 1
	}
	if n < head+len(canary)+16 {
		n = head + len(canary) + 16
	}
	buf := make([]byte, 0, n+len(canary))
	words := []string{"the", "model", "user", "asked", "about", "invoice", "quarterly", "totals", "please", "summarize", "context", "document"}
	for len(buf) < head {
		buf = append(buf, words[rng.IntN(len(words))]...)
		buf = append(buf, ' ')
	}
	buf = append(buf, canary...)
	for len(buf) < n {
		buf = append(buf, ' ')
		buf = append(buf, words[rng.IntN(len(words))]...)
	}
	return string(buf)
}

// class rolls the trace class from the mix.
func (g *generator) class(rng *rand.Rand) string {
	r := rng.Float64()
	switch {
	case r < g.mix.err:
		return "error"
	case r < g.mix.err+g.mix.highCost:
		return "high_cost"
	case r < g.mix.err+g.mix.highCost+g.mix.slow:
		return "slow"
	case r < g.mix.err+g.mix.highCost+g.mix.slow+g.mix.flagged:
		return "flagged"
	default:
		return "boring"
	}
}

// trace generates one trace and accumulates its expected spend.
func (g *generator) trace(rng *rand.Rand, nowNano uint64) genTrace {
	tenant := tenantName(rng.IntN(g.tenants))
	svc := services[rng.IntN(len(services))]
	class := g.class(rng)
	traceID := randID16(rng)
	rootID := randID8(rng)

	// Root duration: boring traces stay well under the slow threshold.
	rootDur := uint64(50e6) + uint64(rng.Int64N(int64(g.slowTh)/2)) // ns
	if class == "slow" {
		rootDur = uint64(g.slowTh) + uint64(rng.Int64N(int64(g.slowTh)))
	}
	start := nowNano - rootDur

	res := otlp.Attrs{
		attr(semconv.AttrServiceName, strv(svc.name)),
		attr(semconv.AttrTenantID, strv(tenant)),
	}

	root := &otlp.Span{
		TraceID: traceID, SpanID: rootID, Name: "POST /" + svc.feature,
		StartTimeUnixNano: otlp.Uint64(start), EndTimeUnixNano: otlp.Uint64(start + rootDur),
		Attributes: otlp.Attrs{attr(semconv.AttrFeature, strv(svc.feature))},
	}
	if class == "flagged" {
		root.Attributes = append(root.Attributes, attr(semconv.AttrSamplingPriority, intv(1)))
	}
	spans := []*otlp.Span{root}

	if svc.name == "rag-pipeline" {
		spans = append(spans, &otlp.Span{
			TraceID: traceID, SpanID: randID8(rng), ParentSpanID: rootID,
			Name:              "vector.search",
			StartTimeUnixNano: otlp.Uint64(start + 1e6), EndTimeUnixNano: otlp.Uint64(start + 30e6),
			Attributes: otlp.Attrs{attr("db.system", strv("hnswdb"))},
		})
	}

	nLLM := 1 + rng.IntN(3)
	var totalCost money.Pico
	var truthCost int64
	canary := "CANARY-" + tenant + "-" + traceID.String()[:8]
	// The canary must land beyond this tenant's truncation cut (see filler).
	canaryOff := 0
	if pol := g.cfg.Payload.For(tenant); pol.Mode == payload.Truncate {
		canaryOff = pol.TruncateBytes
	}
	// Budget boring/error/slow/flagged traces to stay under the cost
	// threshold: high_cost must be the only class that crosses it, or the
	// ground-truth labels lie.
	budget := g.costTh - 1
	for i := 0; i < nLLM; i++ {
		model := g.models[rng.IntN(len(g.models))]
		inTok := int64(50 + rng.IntN(800))
		outTok := int64(20 + rng.IntN(400))
		if class == "high_cost" && i == nLLM-1 {
			// Push the trace decisively over the threshold on its last call.
			outTok += g.tokensToCross(model)
		} else {
			inTok, outTok = g.fitBudget(model, inTok, outTok, &budget)
		}
		cost, _, err := g.prices.Cost(model, inTok, outTok)
		if err != nil {
			panic(err)
		}
		totalCost, _ = money.Add(totalCost, cost)
		truthCost += int64(cost)

		llm := &otlp.Span{
			TraceID: traceID, SpanID: randID8(rng), ParentSpanID: rootID,
			Name:              "chat " + model,
			StartTimeUnixNano: otlp.Uint64(start + uint64(40e6*(i+1))),
			EndTimeUnixNano:   otlp.Uint64(start + uint64(40e6*(i+1)) + 200e6),
			Attributes: otlp.Attrs{
				attr(semconv.AttrSystem, strv("openai")),
				attr(semconv.AttrRequestModel, strv(model)),
				attr(semconv.AttrRespModel, strv(model)),
				attr(semconv.AttrInputTokens, intv(inTok)),
				attr(semconv.AttrOutputTokens, intv(outTok)),
				attr(semconv.AttrPrompt, strv(filler(rng, g.payloadMean/2+rng.IntN(g.payloadMean), canaryOff, canary))),
				attr(semconv.AttrCompletion, strv(filler(rng, g.payloadMean/4+rng.IntN(g.payloadMean/2), canaryOff, canary))),
			},
		}
		if class == "error" && i == 0 {
			llm.Status = &otlp.Status{Code: otlp.StatusError, Message: "upstream 500: model overloaded"}
			root.Status = &otlp.Status{Code: otlp.StatusError, Message: "chat failed"}
		}
		spans = append(spans, llm)
		g.account(tenant, model, inTok, outTok, int64(cost))
	}

	if svc.name == "agent-loop" {
		spans = append(spans, &otlp.Span{
			TraceID: traceID, SpanID: randID8(rng), ParentSpanID: rootID,
			Name:              "tool.execute get_weather",
			StartTimeUnixNano: otlp.Uint64(start + 10e6), EndTimeUnixNano: otlp.Uint64(start + 90e6),
			Attributes: otlp.Attrs{attr("gen_ai.tool.name", strv("get_weather"))},
		})
	}

	g.mu.Lock()
	g.traces++
	g.mu.Unlock()

	return genTrace{
		resource: res,
		spans:    spans,
		truth: TruthLine{
			TraceID: traceID.String(), Tenant: tenant, Class: class,
			MustKeep: class != "boring", Spans: len(spans), CostPico: truthCost,
		},
	}
}

// tokensToCross returns output tokens that push cost past the threshold for
// model, regardless of what the trace already spent.
func (g *generator) tokensToCross(model string) int64 {
	// Find the model's output price by charging one token.
	one, _, err := g.prices.Cost(model, 0, 1)
	if err != nil || one <= 0 {
		return 1 << 20
	}
	return int64(g.costTh)/int64(one) + 2
}

// fitBudget shrinks a call's tokens so cumulative cost stays under budget.
func (g *generator) fitBudget(model string, inTok, outTok int64, budget *money.Pico) (int64, int64) {
	for {
		c, _, err := g.prices.Cost(model, inTok, outTok)
		if err == nil && c < *budget {
			*budget -= c
			return inTok, outTok
		}
		inTok /= 2
		outTok /= 2
		if inTok == 0 && outTok == 0 {
			return 0, 0
		}
	}
}

func (g *generator) account(tenant, model string, inTok, outTok, cost int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.cells == nil {
		g.cells = make(map[cellKey]*ExpectCell)
		g.byTen = make(map[string]*Total)
	}
	c := g.cells[cellKey{tenant, model}]
	if c == nil {
		c = &ExpectCell{Tenant: tenant, Model: model}
		g.cells[cellKey{tenant, model}] = c
	}
	t := g.byTen[tenant]
	if t == nil {
		t = &Total{}
		g.byTen[tenant] = t
	}
	c.Spans++
	c.InputTokens += inTok
	c.OutputTokens += outTok
	c.CostPico += cost
	t.Spans++
	t.InputTokens += inTok
	t.OutputTokens += outTok
	t.CostPico += cost
	g.genai++
}

func (g *generator) snapshotExpect() Expect {
	g.mu.Lock()
	defer g.mu.Unlock()
	e := Expect{ByTenant: make(map[string]Total, len(g.byTen)), GenAISpans: g.genai, TotalTraces: g.traces}
	for k, v := range g.byTen {
		e.ByTenant[k] = *v
	}
	for _, c := range g.cells {
		e.Cells = append(e.Cells, *c)
	}
	sort.Slice(e.Cells, func(i, j int) bool {
		if e.Cells[i].Tenant != e.Cells[j].Tenant {
			return e.Cells[i].Tenant < e.Cells[j].Tenant
		}
		return e.Cells[i].Model < e.Cells[j].Model
	})
	return e
}

func newBufWriter(w io.Writer) *bufio.Writer { return bufio.NewWriterSize(w, 1<<20) }

func writeJSONFile(path string, v any) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
