package pipeline

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/harsha-moparthy/tailpipe/internal/accounting"
	"github.com/harsha-moparthy/tailpipe/internal/otlp"
	"github.com/harsha-moparthy/tailpipe/internal/payload"
	"github.com/harsha-moparthy/tailpipe/internal/pricing"
	"github.com/harsha-moparthy/tailpipe/internal/semconv"
)

func testConfig(t *testing.T) *Config {
	t.Helper()
	dir := t.TempDir()
	c := &Config{}
	c.Listen = "127.0.0.1:0"
	c.StorageDir = filepath.Join(dir, "store")
	c.DecisionLog = filepath.Join(dir, "decisions.jsonl")
	c.Sampling.DecisionWaitMS = 200
	c.Sampling.KeepProbability = 0 // only must-keep classes survive
	c.Sampling.CostThresholdUSD = "0.05"
	c.Sampling.SlowThresholdMS = 5000
	c.Payload.Default = payload.Policy{Mode: payload.Drop}
	c.Payload.Tenants = map[string]payload.Policy{
		"raw-tenant":  {Mode: payload.Raw},
		"drop-tenant": {Mode: payload.Drop},
	}
	c.Pricing = map[string]pricing.ModelPriceConfig{
		"m1": {InputPerMTok: "1.00", OutputPerMTok: "2.00"},
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	return c
}

func startPipeline(t *testing.T, c *Config) *Pipeline {
	t.Helper()
	p, err := New(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Shutdown(t.Context()) })
	return p
}

func strv(s string) otlp.AnyValue { return otlp.AnyValue{StringValue: &s} }
func intv(n int64) otlp.AnyValue  { i := otlp.Int64(n); return otlp.AnyValue{IntValue: &i} }

// mkTrace builds one single-span GenAI trace body for tenant with the given
// trace byte, tokens and error flag.
func mkTrace(tenant string, traceByte byte, inTok, outTok int64, isErr bool, prompt string) []byte {
	var tid otlp.TraceID
	tid[0], tid[15] = traceByte, 1
	var sid otlp.SpanID
	sid[0] = 1
	sp := otlp.Span{
		TraceID: tid, SpanID: sid, Name: "chat m1",
		StartTimeUnixNano: 1_000_000_000, EndTimeUnixNano: 1_200_000_000,
		Attributes: otlp.Attrs{
			{Key: semconv.AttrSystem, Value: strv("openai")},
			{Key: semconv.AttrRequestModel, Value: strv("m1")},
			{Key: semconv.AttrInputTokens, Value: intv(inTok)},
			{Key: semconv.AttrOutputTokens, Value: intv(outTok)},
		},
	}
	if prompt != "" {
		sp.Attributes = append(sp.Attributes, otlp.KeyValue{Key: semconv.AttrPrompt, Value: strv(prompt)})
	}
	if isErr {
		sp.Status = &otlp.Status{Code: otlp.StatusError}
	}
	raw, _ := json.Marshal(&sp)
	req := otlp.ExportRequest{ResourceSpans: []otlp.ResourceSpans{{
		Resource: otlp.Resource{Attributes: otlp.Attrs{
			{Key: semconv.AttrTenantID, Value: strv(tenant)},
			{Key: semconv.AttrServiceName, Value: strv("svc")},
		}},
		ScopeSpans: []otlp.ScopeSpans{{Spans: []json.RawMessage{raw}}},
	}}}
	b, _ := json.Marshal(req)
	return b
}

func post(t *testing.T, addr string, body []byte) *http.Response {
	t.Helper()
	resp, err := http.Post("http://"+addr+"/v1/traces", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp
}

func drain(t *testing.T, addr string) {
	t.Helper()
	resp, err := http.Post("http://"+addr+"/api/drain", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("drain: %d", resp.StatusCode)
	}
}

func getJSON(t *testing.T, addr, path string, v any) {
	t.Helper()
	resp, err := http.Get("http://" + addr + path)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(v); err != nil {
		t.Fatal(err)
	}
}

// End to end: error trace kept and queryable, boring trace dropped and 404,
// redelivered batch accounted once, spend exact.
func TestEndToEnd(t *testing.T) {
	c := testConfig(t)
	p := startPipeline(t, c)
	addr := p.Addr()

	errBody := mkTrace("raw-tenant", 1, 100, 50, true, "the secret prompt")
	borBody := mkTrace("raw-tenant", 2, 10, 5, false, "")
	if r := post(t, addr, errBody); r.StatusCode != 200 {
		t.Fatalf("post: %d", r.StatusCode)
	}
	post(t, addr, borBody)
	post(t, addr, errBody) // redelivery of the whole batch
	drain(t, addr)

	// Spend: exactly one copy of each span. 110 in / 55 out tokens.
	var spend accounting.Snapshot
	getJSON(t, addr, "/api/spend", &spend)
	tot := spend.ByTenant["raw-tenant"]
	if tot.Spans != 2 || tot.InputTokens != 110 || tot.OutputTokens != 55 {
		t.Fatalf("spend: %+v", tot)
	}
	// 110*1e6 + 55*2e6 picodollars
	if int64(tot.CostPico) != 110*1_000_000+55*2_000_000 {
		t.Fatalf("cost: %d", tot.CostPico)
	}
	if spend.DuplicateSpans != 1 {
		t.Fatalf("dupes: %d", spend.DuplicateSpans)
	}

	// Error trace stored and queryable; boring trace dropped -> 404.
	errID := "01000000000000000000000000000001"
	resp, err := http.Get("http://" + addr + "/api/traces/" + errID)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("kept trace not queryable: %d", resp.StatusCode)
	}
	borID := "02000000000000000000000000000001"
	resp, err = http.Get("http://" + addr + "/api/traces/" + borID)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 404 {
		t.Fatalf("dropped trace must 404: %d", resp.StatusCode)
	}

	// Decision log has exactly two decisions, correct classes.
	f, err := os.Open(c.DecisionLog)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	decisions := map[string]DecisionRecord{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var d DecisionRecord
		if err := json.Unmarshal(sc.Bytes(), &d); err != nil {
			t.Fatal(err)
		}
		decisions[d.Trace] = d
	}
	if d := decisions[errID]; !d.Keep || len(d.Class) == 0 || d.Class[0] != "error" {
		t.Fatalf("error decision: %+v", d)
	}
	if d := decisions[borID]; d.Keep {
		t.Fatalf("boring decision: %+v", d)
	}
}

// Payload policy applies to stored spans: raw tenant's prompt survives, drop
// tenant's prompt is gone from disk AND from the trace query API.
func TestPayloadPolicyEndToEnd(t *testing.T) {
	c := testConfig(t)
	p := startPipeline(t, c)
	addr := p.Addr()

	post(t, addr, mkTrace("raw-tenant", 5, 1, 1, true, "RAW-CANARY hello"))
	post(t, addr, mkTrace("drop-tenant", 6, 1, 1, true, "DROP-CANARY hello"))
	drain(t, addr)

	var raw json.RawMessage
	getJSON(t, addr, "/api/traces/05000000000000000000000000000001", &raw)
	if !strings.Contains(string(raw), "RAW-CANARY") {
		t.Fatal("raw tenant payload lost")
	}
	getJSON(t, addr, "/api/traces/06000000000000000000000000000001", &raw)
	if strings.Contains(string(raw), "DROP-CANARY") {
		t.Fatal("drop tenant payload leaked via query API")
	}

	// And nothing on disk either.
	files, _ := filepath.Glob(filepath.Join(c.StorageDir, "segment-*"))
	for _, path := range files {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(b, []byte("DROP-CANARY")) {
			t.Fatalf("payload on disk in %s", path)
		}
	}
}

// Backpressure: a full ingest queue must answer 429 + Retry-After — a
// contract with the client, not an OOM and not a silent drop. The queue is
// filled deterministically by not starting the workers, so this test cannot
// pass or fail by racing the drain.
func TestBackpressure429(t *testing.T) {
	c := testConfig(t)
	c.Ingest.QueueBatches = 1
	p, err := New(c)
	if err != nil {
		t.Fatal(err)
	}
	// No Start(): workers are not running, so the queue cannot drain.
	p.ingestQ <- []otlp.ResourceGroup{} // occupy the single slot

	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/v1/traces", bytes.NewReader(mkTrace("raw-tenant", 1, 1, 1, false, "")))
	p.handleTraces(rec, req)
	if rec.Code != 429 {
		t.Fatalf("full queue answered %d, want 429", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatal("429 without Retry-After: clients cannot back off politely")
	}
	// And the batch was not silently enqueued anyway.
	if len(p.ingestQ) != 1 {
		t.Fatalf("queue depth %d after rejection", len(p.ingestQ))
	}
}

// Malformed spans are rejected via OTLP partial success without poisoning
// the batch, and are visible in metrics.
func TestPartialSuccess(t *testing.T) {
	c := testConfig(t)
	p := startPipeline(t, c)
	addr := p.Addr()

	body := []byte(`{"resourceSpans":[{"resource":{"attributes":[{"key":"tenant.id","value":{"stringValue":"raw-tenant"}}]},"scopeSpans":[{"spans":[
		{"traceId":"bogus","spanId":"0102030405060708","name":"bad"},
		{"traceId":"0a000000000000000000000000000001","spanId":"0102030405060708","name":"ok","startTimeUnixNano":"1","endTimeUnixNano":"2","status":{"code":2}}
	]}]}]}`)
	resp, err := http.Post("http://"+addr+"/v1/traces", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var er otlp.ExportResponse
	if err := json.NewDecoder(resp.Body).Decode(&er); err != nil {
		t.Fatal(err)
	}
	if er.PartialSuccess == nil || er.PartialSuccess.RejectedSpans != 1 {
		t.Fatalf("partial success: %+v", er.PartialSuccess)
	}
	drain(t, addr)
	resp2, err := http.Get("http://" + addr + "/api/traces/0a000000000000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != 200 {
		t.Fatal("good span in a partly-bad batch was lost")
	}
}

// A trace with no tenant.id lands in the quarantine tenant — visible, never
// silently dropped.
func TestQuarantineTenant(t *testing.T) {
	c := testConfig(t)
	p := startPipeline(t, c)
	addr := p.Addr()

	var tid otlp.TraceID
	tid[0], tid[15] = 9, 1
	var sid otlp.SpanID
	sid[0] = 1
	sp := otlp.Span{TraceID: tid, SpanID: sid, Name: "chat m1",
		StartTimeUnixNano: 1, EndTimeUnixNano: 2,
		Attributes: otlp.Attrs{
			{Key: semconv.AttrSystem, Value: strv("openai")},
			{Key: semconv.AttrRequestModel, Value: strv("m1")},
			{Key: semconv.AttrInputTokens, Value: intv(10)},
			{Key: semconv.AttrOutputTokens, Value: intv(10)},
		}}
	raw, _ := json.Marshal(&sp)
	req := otlp.ExportRequest{ResourceSpans: []otlp.ResourceSpans{{
		ScopeSpans: []otlp.ScopeSpans{{Spans: []json.RawMessage{raw}}},
	}}}
	b, _ := json.Marshal(req)
	post(t, addr, b)
	drain(t, addr)

	var spend accounting.Snapshot
	getJSON(t, addr, "/api/spend", &spend)
	if spend.ByTenant[accounting.QuarantineTenant].Spans != 1 {
		t.Fatalf("unattributed spend not quarantined: %+v", spend.ByTenant)
	}
}

// Config validation must fail loudly on unknown fields and bad prices.
func TestConfigRejects(t *testing.T) {
	dir := t.TempDir()
	write := func(s string) string {
		p := filepath.Join(dir, fmt.Sprintf("c%d.json", len(s)))
		os.WriteFile(p, []byte(s), 0o644)
		return p
	}
	if _, err := LoadConfig(write(`{"storage_dir":"x","decision_log":"y","sampling":{"keep_probabilty":0.1}}`)); err == nil {
		t.Fatal("typo'd field must be rejected")
	}
	if _, err := LoadConfig(write(`{"storage_dir":"x","decision_log":"y","pricing":{"m":{"input_per_mtok":"0.0000001","output_per_mtok":"1"}}}`)); err == nil {
		t.Fatal("inexact price must be rejected")
	}
}

// Shutdown must not discard traces still inside their decision window: it
// drains, decides, and stores before stopping. No /api/drain here — the
// SIGTERM path itself is under test.
func TestShutdownDrainsBufferedTraces(t *testing.T) {
	c := testConfig(t)
	c.Sampling.DecisionWaitMS = 60000 // window far in the future: only drain can decide
	p, err := New(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	addr := p.Addr()
	post(t, addr, mkTrace("raw-tenant", 11, 10, 10, true, "must survive shutdown"))
	post(t, addr, mkTrace("raw-tenant", 12, 10, 10, false, ""))
	if err := p.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}

	f, err := os.Open(c.DecisionLog)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	decided := map[string]bool{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var d DecisionRecord
		if err := json.Unmarshal(sc.Bytes(), &d); err != nil {
			t.Fatal(err)
		}
		decided[d.Trace] = d.Keep
	}
	keep, ok := decided["0b000000000000000000000000000001"]
	if !ok || !keep {
		t.Fatalf("error trace not decided/kept across shutdown: %v", decided)
	}
	if _, ok := decided["0c000000000000000000000000000001"]; !ok {
		t.Fatal("boring trace left undecided by shutdown")
	}
	// And the kept trace's bytes reached a segment before close.
	files, _ := filepath.Glob(filepath.Join(c.StorageDir, "segment-*"))
	var total []byte
	for _, path := range files {
		b, _ := os.ReadFile(path)
		total = append(total, b...)
	}
	if !bytes.Contains(total, []byte("must survive shutdown")) {
		t.Fatal("kept trace not flushed to storage by shutdown")
	}
}
