package otlp

import (
	"encoding/json"
	"testing"
)

// Real SDKs disagree on int64/enum encodings; the decoder must take all
// spec-legal forms.
func TestDecodeTolerantForms(t *testing.T) {
	body := `{"resourceSpans":[{"resource":{"attributes":[{"key":"tenant.id","value":{"stringValue":"acme"}}]},"scopeSpans":[{"spans":[
		{"traceId":"0102030405060708090a0b0c0d0e0f10","spanId":"0102030405060708","name":"a",
		 "startTimeUnixNano":"1000","endTimeUnixNano":2000,
		 "status":{"code":"STATUS_CODE_ERROR"},
		 "attributes":[{"key":"gen_ai.usage.input_tokens","value":{"intValue":"42"}},
		               {"key":"gen_ai.usage.output_tokens","value":{"intValue":7}}]},
		{"traceId":"0102030405060708090a0b0c0d0e0f10","spanId":"1112131415161718","name":"b",
		 "startTimeUnixNano":"1000","endTimeUnixNano":"2000","status":{"code":2}}
	]}]}]}`
	groups, rejected, err := DecodeBatch([]byte(body))
	if err != nil || rejected != 0 {
		t.Fatalf("err=%v rejected=%d", err, rejected)
	}
	if len(groups) != 1 || len(groups[0].Spans) != 2 {
		t.Fatalf("groups=%v", groups)
	}
	sp := groups[0].Spans[0].Span
	if !sp.IsError() || sp.StartTimeUnixNano != 1000 || sp.EndTimeUnixNano != 2000 {
		t.Fatalf("span0: %+v", sp)
	}
	if v, ok := sp.Attributes.Get("gen_ai.usage.input_tokens").Int(); !ok || v != 42 {
		t.Fatalf("string intValue not decoded: %v %v", v, ok)
	}
	if !groups[0].Spans[1].Span.IsError() {
		t.Fatal("numeric status code not decoded")
	}
}

func TestDecodePartialReject(t *testing.T) {
	// One malformed span must not poison the batch (OTLP partial success).
	body := `{"resourceSpans":[{"scopeSpans":[{"spans":[
		{"traceId":"zz","spanId":"0102030405060708","name":"bad"},
		{"traceId":"00000000000000000000000000000000","spanId":"0102030405060708","name":"zero-id"},
		{"traceId":"0102030405060708090a0b0c0d0e0f10","spanId":"0102030405060708","name":"good",
		 "startTimeUnixNano":"1","endTimeUnixNano":"2"}
	]}]}]}`
	groups, rejected, err := DecodeBatch([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	if rejected != 2 || len(groups) != 1 || len(groups[0].Spans) != 1 {
		t.Fatalf("rejected=%d groups=%+v", rejected, groups)
	}
}

func TestIDRoundTripAndBase64(t *testing.T) {
	var id TraceID
	if err := json.Unmarshal([]byte(`"0102030405060708090a0b0c0d0e0f10"`), &id); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(id)
	if string(b) != `"0102030405060708090a0b0c0d0e0f10"` {
		t.Fatalf("roundtrip: %s", b)
	}
	// Strict proto3 JSON base64 form (16 bytes -> 24 base64 chars).
	var id2 TraceID
	if err := json.Unmarshal([]byte(`"AQIDBAUGBwgJCgsMDQ4PEA=="`), &id2); err != nil {
		t.Fatal(err)
	}
	if id2 != id {
		t.Fatalf("base64 fallback mismatch: %v vs %v", id2, id)
	}
}

func TestSpanMarshalStableForms(t *testing.T) {
	sp := Span{Name: "x", StartTimeUnixNano: 5, EndTimeUnixNano: 9}
	sp.TraceID[15] = 1
	sp.SpanID[7] = 2
	b, err := json.Marshal(&sp)
	if err != nil {
		t.Fatal(err)
	}
	var back Span
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatalf("own output must decode: %v\n%s", err, b)
	}
	if back.TraceID != sp.TraceID || back.StartTimeUnixNano != 5 {
		t.Fatalf("roundtrip mismatch: %+v", back)
	}
}
