// aigen simulates several AI services emitting OTel GenAI-convention traces
// at controlled rates, and — because it invented the traffic — writes the
// source of truth the pipeline is verified against:
//
//   - a per-trace ground-truth JSONL (class labels: error / high_cost /
//     slow / flagged / boring) for the retention verifier;
//   - an expected-spend JSON (exact picodollar totals per tenant and model,
//     computed with the same integer arithmetic as the collector) for the
//     reconciliation verifier;
//   - client-side stats (latency percentiles per phase, retries, 429s,
//     duplicate batches injected) for the backpressure write-up.
//
// It reads the collector's own config file so class thresholds (cost, slow)
// and prices can never drift between generator and pipeline.
//
// Failure semantics: 429/5xx/transport errors are retried with backoff,
// honoring Retry-After — at-least-once delivery, like a real OTLP client.
// -dup additionally re-sends accepted batches to prove the pipeline's
// exactly-once accounting absorbs redelivery.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/harsha-moparthy/tailpipe/internal/money"
	"github.com/harsha-moparthy/tailpipe/internal/pipeline"
	"github.com/harsha-moparthy/tailpipe/internal/pricing"
)

// TruthLine is one generated trace's ground truth.
type TruthLine struct {
	TraceID  string `json:"traceId"`
	Tenant   string `json:"tenant"`
	Class    string `json:"class"`
	MustKeep bool   `json:"mustKeep"`
	Spans    int    `json:"spans"`
	CostPico int64  `json:"costPicodollars"`
}

// ExpectCell is expected spend for one (tenant, model).
type ExpectCell struct {
	Tenant       string `json:"tenant"`
	Model        string `json:"model"`
	Spans        int64  `json:"spans"`
	InputTokens  int64  `json:"input_tokens"`
	OutputTokens int64  `json:"output_tokens"`
	CostPico     int64  `json:"cost_picodollars"`
}

// Expect is the expected-spend file.
type Expect struct {
	Cells       []ExpectCell     `json:"cells"`
	ByTenant    map[string]Total `json:"by_tenant"`
	GenAISpans  int64            `json:"genai_spans"`
	TotalTraces int64            `json:"total_traces"`
}

// Total is a tenant-level expectation.
type Total struct {
	Spans        int64 `json:"spans"`
	InputTokens  int64 `json:"input_tokens"`
	OutputTokens int64 `json:"output_tokens"`
	CostPico     int64 `json:"cost_picodollars"`
}

// PhaseStat is client-observed behavior during one phase.
type PhaseStat struct {
	Name        string  `json:"name"`
	TargetRate  float64 `json:"target_traces_per_sec"`
	DurationSec float64 `json:"duration_sec"`
	Traces      int64   `json:"traces_sent"`
	Batches     int64   `json:"batches_sent"`
	Retries     int64   `json:"retries"`
	Resp429     int64   `json:"responses_429"`
	AttemptP50  float64 `json:"attempt_p50_ms"`
	AttemptP95  float64 `json:"attempt_p95_ms"`
	AttemptP99  float64 `json:"attempt_p99_ms"`
	AttemptMax  float64 `json:"attempt_max_ms"`
	AchievedRPS float64 `json:"achieved_traces_per_sec"`
}

// ClientStats is the -client-stats output.
type ClientStats struct {
	Phases     []PhaseStat `json:"phases"`
	DupBatches int64       `json:"duplicate_batches_sent"`
	DupSpans   int64       `json:"duplicate_spans_sent"`
	GiveUps    int64       `json:"give_ups"`
}

type phase struct {
	dur  time.Duration
	rate float64 // traces/sec, 0 = unthrottled
}

func parsePhases(s string, fallbackRate float64, fallbackDur time.Duration) ([]phase, error) {
	if s == "" {
		return []phase{{dur: fallbackDur, rate: fallbackRate}}, nil
	}
	var out []phase
	for _, part := range strings.Split(s, ",") {
		bits := strings.Split(part, "@")
		if len(bits) != 2 {
			return nil, fmt.Errorf("phase %q: want DURATION@RATE", part)
		}
		d, err := time.ParseDuration(bits[0])
		if err != nil {
			return nil, fmt.Errorf("phase %q: %v", part, err)
		}
		r, err := strconv.ParseFloat(bits[1], 64)
		if err != nil {
			return nil, fmt.Errorf("phase %q: %v", part, err)
		}
		out = append(out, phase{dur: d, rate: r})
	}
	return out, nil
}

type mix struct {
	err, highCost, slow, flagged float64
}

func parseMix(s string) (mix, error) {
	m := mix{}
	if s == "" {
		return m, nil
	}
	for _, part := range strings.Split(s, ",") {
		kv := strings.Split(part, "=")
		if len(kv) != 2 {
			return m, fmt.Errorf("mix %q: want key=frac", part)
		}
		f, err := strconv.ParseFloat(kv[1], 64)
		if err != nil || f < 0 || f > 1 {
			return m, fmt.Errorf("mix %q: bad fraction", part)
		}
		switch kv[0] {
		case "error":
			m.err = f
		case "high_cost":
			m.highCost = f
		case "slow":
			m.slow = f
		case "flagged":
			m.flagged = f
		default:
			return m, fmt.Errorf("mix: unknown class %q", kv[0])
		}
	}
	if m.err+m.highCost+m.slow+m.flagged > 1 {
		return m, fmt.Errorf("mix fractions sum past 1")
	}
	return m, nil
}

func main() {
	var (
		target    = flag.String("target", "http://127.0.0.1:4318", "collector base URL")
		cfgPath   = flag.String("config", "configs/tailpiped.json", "collector config (prices, thresholds)")
		tenants   = flag.Int("tenants", 8, "number of tenants")
		traces    = flag.Int("traces", 10000, "total traces (ignored when -phases set)")
		rate      = flag.Float64("rate", 0, "traces/sec (0 = unthrottled; ignored when -phases set)")
		phasesStr = flag.String("phases", "", "e.g. 20s@2000,10s@10000,20s@2000")
		batch     = flag.Int("batch", 50, "traces per export request")
		conns     = flag.Int("conns", 8, "parallel senders")
		mixStr    = flag.String("mix", "error=0.01,high_cost=0.02,slow=0.02,flagged=0.005", "class mix")
		dup       = flag.Float64("dup", 0, "probability an accepted batch is re-sent (redelivery injection)")
		payloadB  = flag.Int("payload-bytes", 1024, "mean prompt payload size")
		seed      = flag.Uint64("seed", 1, "rng seed")
		truthPath = flag.String("truth", "", "ground-truth traces JSONL out")
		expPath   = flag.String("expect", "", "expected spend JSON out")
		statsPath = flag.String("client-stats", "", "client stats JSON out")
		useGzip   = flag.Bool("gzip", false, "gzip request bodies")
	)
	flag.Parse()

	cfg, err := pipeline.LoadConfig(*cfgPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}
	prices, err := pricing.Load(cfg.Pricing)
	if err != nil {
		log.Fatalf("pricing: %v", err)
	}
	costTh, err := money.ParseUSD(cfg.Sampling.CostThresholdUSD)
	if err != nil {
		log.Fatalf("cost threshold: %v", err)
	}
	slowTh := time.Duration(cfg.Sampling.SlowThresholdMS) * time.Millisecond
	m, err := parseMix(*mixStr)
	if err != nil {
		log.Fatal(err)
	}
	phases, err := parsePhases(*phasesStr, *rate, 0)
	if err != nil {
		log.Fatal(err)
	}

	g := &generator{
		cfg: cfg, prices: prices, models: prices.Models(),
		costTh: costTh, slowTh: slowTh, mix: m,
		tenants: *tenants, payloadMean: *payloadB,
	}
	if len(g.models) == 0 {
		log.Fatal("no models priced in config")
	}

	run := &runner{
		gen: g, target: *target, batch: *batch, conns: *conns,
		dupProb: *dup, seed: *seed, useGzip: *useGzip,
		client: &http.Client{Timeout: 30 * time.Second},
	}

	var truthW *json.Encoder
	if *truthPath != "" {
		f, err := os.Create(*truthPath)
		if err != nil {
			log.Fatal(err)
		}
		defer f.Close()
		bw := newBufWriter(f)
		defer bw.Flush()
		truthW = json.NewEncoder(bw)
	}
	run.truth = truthW

	stats := run.run(phases, *traces)

	if *expPath != "" {
		if err := writeJSONFile(*expPath, run.expect()); err != nil {
			log.Fatal(err)
		}
	}
	if *statsPath != "" {
		if err := writeJSONFile(*statsPath, stats); err != nil {
			log.Fatal(err)
		}
	}
	b, _ := json.MarshalIndent(stats, "", "  ")
	fmt.Println(string(b))
	if stats.GiveUps > 0 {
		log.Fatalf("%d batches gave up after retries; accounting claims void for this run", stats.GiveUps)
	}
}
