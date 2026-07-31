// Package pipeline wires the collector: OTLP/HTTP ingest -> accounting ->
// tail sampling -> payload policy -> storage, with bounded queues at every
// hand-off.
//
// The backpressure design in one paragraph: the HTTP handler decodes a batch
// and offers it to a bounded batch queue without blocking; if the queue is
// full the client gets 429 + Retry-After, which OTLP clients treat as
// retryable. Ingest workers push spans to the (bounded) sampler queue with a
// blocking send, the sampler pushes kept traces to the (bounded) store queue
// with a blocking send — so a slow disk backs up to the sampler, the sampler
// backs up to the workers, the workers back up to the batch queue, and the
// batch queue turns into 429s at the edge. Load is shed at the cheapest
// point (before buffering), the shed is visible to the client (retryable
// status, not silent drop), and the retry is absorbed exactly-once by the
// accounting dedupe. Nothing in the middle drops data to save itself.
package pipeline

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/harsha-moparthy/tailpipe/internal/accounting"
	"github.com/harsha-moparthy/tailpipe/internal/metrics"
	"github.com/harsha-moparthy/tailpipe/internal/otlp"
	"github.com/harsha-moparthy/tailpipe/internal/payload"
	"github.com/harsha-moparthy/tailpipe/internal/pricing"
	"github.com/harsha-moparthy/tailpipe/internal/semconv"
	"github.com/harsha-moparthy/tailpipe/internal/storage"
	"github.com/harsha-moparthy/tailpipe/internal/tailsample"
)

// DecisionRecord is one line of the decision log — the audit trail the
// retention verifier replays against ground truth.
type DecisionRecord struct {
	Trace    string   `json:"traceId"`
	Tenant   string   `json:"tenant"`
	Keep     bool     `json:"keep"`
	Class    []string `json:"class,omitempty"`
	Lucky    bool     `json:"lucky,omitempty"`
	Spans    int      `json:"spans"`
	Bytes    int      `json:"wireBytes"`
	Salvaged bool     `json:"salvaged,omitempty"`
	Early    bool     `json:"early,omitempty"`
	Late     bool     `json:"late,omitempty"`
}

type storeJob struct {
	line storage.Line
}

// Pipeline is one running collector.
type Pipeline struct {
	cfg    *Config
	prices *pricing.Table
	ledger *accounting.Ledger
	store  *storage.Store
	audit  *payload.Audit
	reg    *metrics.Registry

	ingestQ  chan []otlp.ResourceGroup
	samplerQ chan *tailsample.Span
	storeQ   chan storeJob

	inflightBatches atomic.Int64
	storeEnq        atomic.Int64
	storeDone       atomic.Int64

	decisionF *os.File
	decisionW *bufio.Writer

	buf *tailsample.Buffer

	srv    *http.Server
	lis    net.Listener
	wg     sync.WaitGroup
	drain  chan chan struct{}
	statsQ chan chan tailsample.Stats
	stopCh chan struct{}

	// metrics
	mReqs, m429, mSpans, mMalformed, mDupes  *metrics.Counter
	mDecided, mKept, mStoredBytes, mSalvaged *metrics.Counter
	gIngestQ, gSamplerQ, gStoreQ, gBuffered  *metrics.Gauge
	hIngest                                  *metrics.Histogram
}

// New builds a pipeline from config. Call Start to serve.
func New(cfg *Config) (*Pipeline, error) {
	prices, err := pricing.Load(cfg.Pricing)
	if err != nil {
		return nil, err
	}
	st, err := storage.Open(cfg.StorageDir, int64(cfg.Storage.SealAtMB)<<20)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(cfg.DecisionLog), 0o755); err != nil {
		return nil, err
	}
	df, err := os.Create(cfg.DecisionLog)
	if err != nil {
		return nil, err
	}
	p := &Pipeline{
		cfg:       cfg,
		prices:    prices,
		ledger:    accounting.New(prices, time.Duration(cfg.Accounting.DedupeRotationSec)*time.Second),
		store:     st,
		audit:     payload.NewAudit(),
		reg:       metrics.NewRegistry(),
		ingestQ:   make(chan []otlp.ResourceGroup, cfg.Ingest.QueueBatches),
		samplerQ:  make(chan *tailsample.Span, cfg.Ingest.SamplerQueueSpans),
		storeQ:    make(chan storeJob, cfg.Ingest.StoreQueue),
		decisionF: df,
		decisionW: bufio.NewWriterSize(df, 1<<20),
		drain:     make(chan chan struct{}),
		statsQ:    make(chan chan tailsample.Stats),
		stopCh:    make(chan struct{}),
	}
	p.buf = tailsample.New(cfg.samplerConfig(), p.emit)

	p.mReqs = p.reg.Counter("tailpipe_ingest_requests_total")
	p.m429 = p.reg.Counter("tailpipe_ingest_rejected_429_total")
	p.mSpans = p.reg.Counter("tailpipe_ingest_spans_total")
	p.mMalformed = p.reg.Counter("tailpipe_ingest_malformed_spans_total")
	p.mDupes = p.reg.Counter("tailpipe_duplicate_spans_total")
	p.mDecided = p.reg.Counter("tailpipe_decided_traces_total")
	p.mKept = p.reg.Counter("tailpipe_kept_traces_total")
	p.mSalvaged = p.reg.Counter("tailpipe_salvaged_traces_total")
	p.mStoredBytes = p.reg.Counter("tailpipe_stored_bytes_total")
	p.gIngestQ = p.reg.Gauge("tailpipe_ingest_queue_depth")
	p.gSamplerQ = p.reg.Gauge("tailpipe_sampler_queue_depth")
	p.gStoreQ = p.reg.Gauge("tailpipe_store_queue_depth")
	p.gBuffered = p.reg.Gauge("tailpipe_buffered_traces")
	p.hIngest = p.reg.Histogram("tailpipe_ingest_seconds",
		0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5)
	return p, nil
}

// emit runs on the sampler goroutine for every decision.
func (p *Pipeline) emit(d tailsample.Decision, spans []*tailsample.Span) {
	rec := DecisionRecord{
		Trace: d.Trace.String(), Tenant: d.Tenant, Keep: d.Keep,
		Class: d.Class.Strings(), Lucky: d.Lucky, Spans: d.Spans,
		Bytes: d.WireBytes, Salvaged: d.Salvaged, Early: d.Early, Late: d.Late,
	}
	b, _ := json.Marshal(rec)
	p.decisionW.Write(b)
	p.decisionW.WriteByte('\n')

	p.store.AccountEligible(d.Tenant, d.Spans, d.WireBytes)
	if !d.Late && !d.Salvaged {
		p.mDecided.Inc()
	}
	if d.Salvaged {
		p.mSalvaged.Inc()
	}
	if !d.Keep {
		return
	}
	if !d.Late {
		p.mKept.Inc()
	}
	otlpSpans := make([]*otlp.Span, len(spans))
	tenant := d.Tenant
	for i, s := range spans {
		otlpSpans[i] = s.Span
		if s.Tenant != "" {
			tenant = s.Tenant
		}
	}
	p.storeEnq.Add(1)
	p.storeQ <- storeJob{line: storage.Line{
		TraceID: d.Trace, Tenant: tenant, Class: d.Class.Strings(),
		Salvaged: d.Salvaged, Spans: otlpSpans,
	}}
}

// Start binds the listener and launches all stages.
func (p *Pipeline) Start() error {
	lis, err := net.Listen("tcp", p.cfg.Listen)
	if err != nil {
		return err
	}
	p.lis = lis

	for i := 0; i < p.cfg.Ingest.Workers; i++ {
		p.wg.Add(1)
		go p.ingestWorker()
	}
	p.wg.Add(1)
	go p.samplerLoop()
	for i := 0; i < p.cfg.Ingest.StoreWorkers; i++ {
		p.wg.Add(1)
		go p.storeWorker()
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/traces", p.handleTraces)
	mux.HandleFunc("GET /api/spend", p.handleSpend)
	mux.HandleFunc("GET /api/stats", p.handleStats)
	mux.HandleFunc("GET /api/traces/{id}", p.handleGetTrace)
	mux.HandleFunc("POST /api/drain", p.handleDrain)
	mux.HandleFunc("GET /metrics", p.handleMetrics)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok\n"))
	})
	p.srv = &http.Server{Handler: mux}
	go p.srv.Serve(lis)
	return nil
}

// Addr returns the bound listen address.
func (p *Pipeline) Addr() string { return p.lis.Addr().String() }

func (p *Pipeline) handleTraces(w http.ResponseWriter, r *http.Request) {
	t0 := time.Now()
	p.mReqs.Inc()

	var body io.Reader = http.MaxBytesReader(w, r.Body, p.cfg.Ingest.MaxBodyBytes)
	if r.Header.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(body)
		if err != nil {
			httpError(w, http.StatusBadRequest, "bad gzip body")
			return
		}
		defer zr.Close()
		body = zr
	}
	raw, err := io.ReadAll(body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			httpError(w, http.StatusRequestEntityTooLarge, "body too large")
			return
		}
		httpError(w, http.StatusBadRequest, "read body")
		return
	}
	groups, rejected, err := otlp.DecodeBatch(raw)
	if err != nil {
		httpError(w, http.StatusBadRequest, err.Error())
		return
	}
	p.mMalformed.Add(int64(rejected))

	if len(groups) > 0 {
		p.inflightBatches.Add(1)
		select {
		case p.ingestQ <- groups:
		default:
			// Queue full: shed at the edge, retryably. Undo inflight.
			p.inflightBatches.Add(-1)
			p.m429.Inc()
			w.Header().Set("Retry-After", "1")
			httpError(w, http.StatusTooManyRequests, "ingest queue full")
			return
		}
	}
	p.gIngestQ.Set(int64(len(p.ingestQ)))

	w.Header().Set("Content-Type", "application/json")
	resp := otlp.ExportResponse{}
	if rejected > 0 {
		resp.PartialSuccess = &otlp.PartialSuccess{
			RejectedSpans: otlp.Int64(rejected),
			ErrorMessage:  "malformed spans were rejected",
		}
	}
	json.NewEncoder(w).Encode(resp)
	p.hIngest.ObserveNanos(time.Since(t0).Nanoseconds())
}

func httpError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]any{"code": code, "message": msg})
}

func (p *Pipeline) ingestWorker() {
	defer p.wg.Done()
	for {
		select {
		case <-p.stopCh:
			return
		case groups := <-p.ingestQ:
			for gi := range groups {
				g := &groups[gi]
				tenant := semconv.Tenant(g.Resource)
				if tenant == "" {
					tenant = accounting.QuarantineTenant
				}
				service := semconv.Service(g.Resource)
				for _, ds := range g.Spans {
					p.mSpans.Inc()
					gen := semconv.Extract(ds.Span)
					fresh, cost, err := p.ledger.Record(tenant, ds.Span, gen)
					if err != nil {
						// Cost overflow: account nothing silently — count it.
						p.reg.Counter("tailpipe_accounting_errors_total").Inc()
					}
					if !fresh {
						p.mDupes.Inc()
						// Still forward: the buffer dedupes per trace, and a
						// late redelivery after a keep decision must reach
						// storage exactly like any late span... no — a dup of
						// a stored span would double-store. The buffer's
						// per-trace seen-set handles the buffered case; the
						// decided case is handled here: a duplicate never
						// creates new stored data, so drop it now.
						continue
					}
					p.samplerQ <- &tailsample.Span{
						Tenant: tenant, Service: service, Span: ds.Span,
						WireBytes: ds.WireBytes, CostPico: cost, ForceKeep: gen.ForceKeep,
					}
				}
			}
			p.inflightBatches.Add(-1)
			p.gSamplerQ.Set(int64(len(p.samplerQ)))
		}
	}
}

func (p *Pipeline) samplerLoop() {
	defer p.wg.Done()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-p.stopCh:
			return
		case s := <-p.samplerQ:
			p.buf.Add(time.Now(), s)
		case now := <-tick.C:
			p.buf.Sweep(now)
			p.decisionW.Flush()
			st := p.buf.Stats()
			p.gBuffered.Set(int64(st.Buffered))
			p.gStoreQ.Set(int64(len(p.storeQ)))
		case reply := <-p.statsQ:
			reply <- p.buf.Stats()
		case done := <-p.drain:
			// Consume whatever is already queued, then force all decisions.
		drainLoop:
			for {
				select {
				case s := <-p.samplerQ:
					p.buf.Add(time.Now(), s)
				default:
					break drainLoop
				}
			}
			p.buf.Drain()
			p.decisionW.Flush()
			close(done)
		}
	}
}

func (p *Pipeline) storeWorker() {
	defer p.wg.Done()
	for {
		select {
		case <-p.stopCh:
			return
		case job := <-p.storeQ:
			pol := p.cfg.Payload.For(job.line.Tenant)
			for _, sp := range job.line.Spans {
				payload.Apply(sp, job.line.Tenant, pol, p.audit)
			}
			n, err := p.store.WriteTrace(job.line)
			if err != nil {
				p.reg.Counter("tailpipe_storage_errors_total").Inc()
			}
			p.mStoredBytes.Add(int64(n))
			p.storeDone.Add(1)
		}
	}
}

func (p *Pipeline) handleSpend(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, p.ledger.Snapshot())
}

// StatsResponse is /api/stats.
type StatsResponse struct {
	Sampler tailsample.Stats                              `json:"sampler"`
	Storage storage.Stats                                 `json:"storage"`
	Audit   map[string]map[payload.Mode]payload.AuditCell `json:"payload_audit"`
	Ingest  map[string]int64                              `json:"ingest"`
}

func (p *Pipeline) handleStats(w http.ResponseWriter, _ *http.Request) {
	// Sampler stats are owned by the sampler goroutine (the buffer is
	// deliberately unsynchronized), so the snapshot is taken ON that
	// goroutine via a rendezvous channel rather than racing it from here.
	reply := make(chan tailsample.Stats, 1)
	var st tailsample.Stats
	select {
	case p.statsQ <- reply:
		st = <-reply
	case <-time.After(2 * time.Second):
		httpError(w, http.StatusServiceUnavailable, "sampler busy")
		return
	}
	writeJSON(w, StatsResponse{
		Sampler: st,
		Storage: p.store.Snapshot(),
		Audit:   p.audit.Snapshot(),
		Ingest: map[string]int64{
			"requests":            p.mReqs.Value(),
			"rejected_429":        p.m429.Value(),
			"spans":               p.mSpans.Value(),
			"malformed_spans":     p.mMalformed.Value(),
			"duplicate_spans":     p.mDupes.Value(),
			"ingest_queue_depth":  int64(len(p.ingestQ)),
			"sampler_queue_depth": int64(len(p.samplerQ)),
			"store_queue_depth":   int64(len(p.storeQ)),
		},
	})
}

func (p *Pipeline) handleGetTrace(w http.ResponseWriter, r *http.Request) {
	idHex := r.PathValue("id")
	raw, err := hex.DecodeString(idHex)
	if err != nil || len(raw) != 16 {
		httpError(w, http.StatusBadRequest, "trace id must be 32 hex chars")
		return
	}
	var id otlp.TraceID
	copy(id[:], raw)
	lines, err := p.store.Get(id)
	if err != nil {
		httpError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if len(lines) == 0 {
		httpError(w, http.StatusNotFound, "trace not stored (dropped by sampling, or unknown)")
		return
	}
	writeJSON(w, lines)
}

// handleDrain quiesces the pipeline: waits for in-flight batches, forces all
// sampling decisions, waits for storage, flushes. Used at end of load runs
// so verification sees final state; not a production endpoint.
func (p *Pipeline) handleDrain(w http.ResponseWriter, r *http.Request) {
	deadline := time.Now().Add(60 * time.Second)
	for p.inflightBatches.Load() > 0 || len(p.ingestQ) > 0 || len(p.samplerQ) > 0 {
		if time.Now().After(deadline) {
			httpError(w, http.StatusServiceUnavailable, "drain timed out waiting for ingest")
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	done := make(chan struct{})
	p.drain <- done
	<-done
	for p.storeDone.Load() < p.storeEnq.Load() {
		if time.Now().After(deadline) {
			httpError(w, http.StatusServiceUnavailable, "drain timed out waiting for storage")
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := p.store.Flush(); err != nil {
		httpError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, map[string]string{"status": "drained"})
}

func (p *Pipeline) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	p.reg.Write(w)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}

// Shutdown stops accepting exports, then quiesces in dependency order:
// queued ingest is consumed, every buffered trace is force-decided, storage
// catches up — and only then are the stages stopped. Skipping the drain
// would silently discard every trace still inside its decision window.
func (p *Pipeline) Shutdown(ctx context.Context) error {
	if p.srv != nil {
		p.srv.Shutdown(ctx)
	}
	deadline := time.Now().Add(15 * time.Second)
	for (p.inflightBatches.Load() > 0 || len(p.ingestQ) > 0 || len(p.samplerQ) > 0) &&
		time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	done := make(chan struct{})
	select {
	case p.drain <- done:
		<-done
	case <-time.After(5 * time.Second):
		// Sampler wedged; fall through and stop anyway rather than hang.
	}
	for p.storeDone.Load() < p.storeEnq.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	close(p.stopCh)
	p.wg.Wait()
	p.decisionW.Flush()
	p.decisionF.Close()
	return p.store.Close()
}
