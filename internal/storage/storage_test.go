package storage

import (
	"strings"
	"testing"

	"github.com/harsha-moparthy/tailpipe/internal/otlp"
)

func line(traceByte byte, tenant string, payload string) Line {
	sp := &otlp.Span{Name: "s", StartTimeUnixNano: 1, EndTimeUnixNano: 2}
	sp.TraceID[0] = traceByte
	sp.SpanID[0] = 1
	if payload != "" {
		sp.Attributes = otlp.Attrs{{Key: "gen_ai.prompt", Value: otlp.AnyValue{StringValue: &payload}}}
	}
	return Line{TraceID: sp.TraceID, Tenant: tenant, Spans: []*otlp.Span{sp}}
}

func TestWriteGetRoundtrip(t *testing.T) {
	s, err := Open(t.TempDir(), 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	l := line(1, "acme", "hello")
	if _, err := s.WriteTrace(l); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(l.TraceID)
	if err != nil || len(got) != 1 {
		t.Fatalf("get: %v %v", got, err)
	}
	if got[0].Tenant != "acme" || len(got[0].Spans) != 1 || got[0].Spans[0].Name != "s" {
		t.Fatalf("roundtrip: %+v", got[0])
	}
	var missing otlp.TraceID
	missing[0] = 99
	if got, _ := s.Get(missing); got != nil {
		t.Fatal("phantom trace")
	}
}

// Reads must survive segment sealing: the raw file is gone, the gz replaces
// it, and the trace is still found.
func TestGetAfterSeal(t *testing.T) {
	s, err := Open(t.TempDir(), 200) // tiny: seals after ~1 line
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	l1 := line(1, "acme", strings.Repeat("x", 300))
	l2 := line(2, "acme", "second")
	s.WriteTrace(l1) // exceeds 200 bytes -> seals segment 0
	s.WriteTrace(l2)
	got, err := s.Get(l1.TraceID)
	if err != nil || len(got) != 1 || got[0].TraceID != l1.TraceID {
		t.Fatalf("sealed read: %+v %v", got, err)
	}
	st := s.Snapshot()
	if st.Segments < 2 || st.SealedBytes == 0 {
		t.Fatalf("seal did not happen: %+v", st)
	}
}

func TestAccounting(t *testing.T) {
	s, err := Open(t.TempDir(), 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.AccountEligible("acme", 3, 1000) // a dropped trace
	n, _ := s.WriteTrace(line(1, "acme", "kept"))
	st := s.Snapshot()
	tb := st.ByTenant["acme"]
	if tb.EligibleBytes != 1000 || tb.EligibleSpans != 3 {
		t.Fatalf("eligible: %+v", tb)
	}
	if tb.StoredBytes != int64(n) || tb.StoredTraces != 1 {
		t.Fatalf("stored: %+v", tb)
	}
}
