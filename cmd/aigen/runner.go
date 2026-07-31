package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/harsha-moparthy/tailpipe/internal/otlp"
)

// runner drives the generator against the collector.
type runner struct {
	gen     *generator
	target  string
	batch   int
	conns   int
	dupProb float64
	seed    uint64
	useGzip bool
	client  *http.Client
	truth   *json.Encoder
	truthMu sync.Mutex

	dupBatches atomic.Int64
	dupSpans   atomic.Int64
	giveUps    atomic.Int64
}

func (r *runner) expect() Expect { return r.gen.snapshotExpect() }

// buildBody marshals a batch of traces into one OTLP export request.
// Each trace keeps its own resource (its tenant), matching how per-tenant
// SDKs batch in practice.
func buildBody(ts []genTrace) ([]byte, int) {
	req := otlp.ExportRequest{}
	spanCount := 0
	for _, t := range ts {
		raws := make([]json.RawMessage, 0, len(t.spans))
		for _, sp := range t.spans {
			b, err := json.Marshal(sp)
			if err != nil {
				panic(err)
			}
			raws = append(raws, b)
			spanCount++
		}
		req.ResourceSpans = append(req.ResourceSpans, otlp.ResourceSpans{
			Resource:   otlp.Resource{Attributes: t.resource},
			ScopeSpans: []otlp.ScopeSpans{{Scope: &otlp.Scope{Name: "aigen"}, Spans: raws}},
		})
	}
	b, err := json.Marshal(req)
	if err != nil {
		panic(err)
	}
	return b, spanCount
}

// send delivers one body at-least-once. Returns attempts made, 429s seen,
// and the latency of each attempt.
func (r *runner) send(body []byte, lat *[]float64) (retries, resp429 int64, ok bool) {
	payload := body
	headers := map[string]string{"Content-Type": "application/json"}
	if r.useGzip {
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		zw.Write(body)
		zw.Close()
		payload = buf.Bytes()
		headers["Content-Encoding"] = "gzip"
	}
	backoff := 100 * time.Millisecond
	for attempt := 0; attempt < 12; attempt++ {
		req, err := http.NewRequest("POST", r.target+"/v1/traces", bytes.NewReader(payload))
		if err != nil {
			panic(err)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		t0 := time.Now()
		resp, err := r.client.Do(req)
		*lat = append(*lat, float64(time.Since(t0).Nanoseconds())/1e6)
		if err == nil {
			resp.Body.Close()
			switch {
			case resp.StatusCode == 200:
				return retries, resp429, true
			case resp.StatusCode == 429 || resp.StatusCode >= 500:
				if resp.StatusCode == 429 {
					resp429++
				}
				if ra := resp.Header.Get("Retry-After"); ra != "" {
					if s, err := strconv.Atoi(ra); err == nil {
						backoff = time.Duration(s) * time.Second / 4
					}
				}
			default:
				// Non-retryable client error: fail fast, loudly.
				log.Fatalf("collector answered %d; body was %d bytes", resp.StatusCode, len(payload))
			}
		}
		retries++
		time.Sleep(backoff + time.Duration(rand.Int64N(int64(backoff))))
		if backoff < 2*time.Second {
			backoff *= 2
		}
	}
	r.giveUps.Add(1)
	return retries, resp429, false
}

func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(p * float64(len(sorted)-1))
	return sorted[i]
}

// run executes all phases and returns client stats. When phases carry a
// zero duration, -traces bounds the run instead.
func (r *runner) run(phases []phase, totalTraces int) ClientStats {
	stats := ClientStats{}
	nowNano := uint64(time.Now().UnixNano())

	for pi, ph := range phases {
		name := fmt.Sprintf("phase-%d", pi)
		var (
			mu      sync.Mutex
			lats    []float64
			sentTr  atomic.Int64
			sentBa  atomic.Int64
			retries atomic.Int64
			r429    atomic.Int64
		)
		start := time.Now()
		var wg sync.WaitGroup
		stop := make(chan struct{})
		if ph.dur > 0 {
			go func() { time.Sleep(ph.dur); close(stop) }()
		}

		perConn := (totalTraces + r.conns - 1) / r.conns
		for c := 0; c < r.conns; c++ {
			wg.Add(1)
			go func(conn int) {
				defer wg.Done()
				rng := rand.New(rand.NewPCG(r.seed, uint64(conn)*7919+uint64(pi)))
				var myLats []float64
				sent := 0
				// Pace per connection: each conn owns rate/conns traces/s,
				// so one batch every batch*conns/rate seconds.
				var interval time.Duration
				if ph.rate > 0 {
					interval = time.Duration(float64(time.Second) * float64(r.batch) * float64(r.conns) / ph.rate)
				}
				next := time.Now()
				for {
					select {
					case <-stop:
						mu.Lock()
						lats = append(lats, myLats...)
						mu.Unlock()
						return
					default:
					}
					if ph.dur == 0 && sent >= perConn {
						mu.Lock()
						lats = append(lats, myLats...)
						mu.Unlock()
						return
					}
					n := r.batch
					if ph.dur == 0 && perConn-sent < n {
						n = perConn - sent
					}
					ts := make([]genTrace, n)
					for i := range ts {
						ts[i] = r.gen.trace(rng, nowNano)
					}
					body, spanCount := buildBody(ts)
					re, s429, ok := r.send(body, &myLats)
					retries.Add(re)
					r429.Add(s429)
					if !ok {
						continue
					}
					sentTr.Add(int64(n))
					sentBa.Add(1)
					sent += n
					if r.truth != nil {
						r.truthMu.Lock()
						for i := range ts {
							r.truth.Encode(ts[i].truth)
						}
						r.truthMu.Unlock()
					}
					// Redelivery injection: the same batch again, verbatim.
					if r.dupProb > 0 && rng.Float64() < r.dupProb {
						if _, _, ok := r.send(body, &myLats); ok {
							r.dupBatches.Add(1)
							r.dupSpans.Add(int64(spanCount))
						}
					}
					if interval > 0 {
						next = next.Add(interval)
						if d := time.Until(next); d > 0 {
							select {
							case <-time.After(d):
							case <-stop:
							}
						}
					}
				}
			}(c)
		}
		wg.Wait()
		elapsed := time.Since(start).Seconds()
		sort.Float64s(lats)
		stats.Phases = append(stats.Phases, PhaseStat{
			Name: name, TargetRate: ph.rate, DurationSec: elapsed,
			Traces: sentTr.Load(), Batches: sentBa.Load(),
			Retries: retries.Load(), Resp429: r429.Load(),
			AttemptP50: pct(lats, 0.50), AttemptP95: pct(lats, 0.95),
			AttemptP99: pct(lats, 0.99), AttemptMax: pct(lats, 1.0),
			AchievedRPS: float64(sentTr.Load()) / elapsed,
		})
	}
	stats.DupBatches = r.dupBatches.Load()
	stats.DupSpans = r.dupSpans.Load()
	stats.GiveUps = r.giveUps.Load()
	return stats
}
