// Package otlp implements the subset of OTLP/HTTP (JSON encoding) that a
// trace collector needs, in stdlib only.
//
// The decoder is tolerant in exactly the ways the proto3 JSON mapping
// requires of a receiver, because real SDKs disagree here:
//   - 64-bit integers (timestamps, token counts) arrive as JSON strings per
//     the proto3 mapping, but several exporters emit bare numbers; both are
//     accepted.
//   - Enums (span kind, status code) arrive as either the integer or the
//     symbolic name ("STATUS_CODE_ERROR"); both are accepted.
//   - Trace and span IDs are hex per the OTLP spec's explicit carve-out from
//     proto3 JSON (which would base64 them); base64 of the right decoded
//     length is accepted too, because some exporters ship it anyway.
//
// The encoder always emits the spec form: hex IDs, string int64s.
package otlp

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// TraceID is a 16-byte W3C trace ID.
type TraceID [16]byte

// SpanID is an 8-byte span ID.
type SpanID [8]byte

var (
	zeroTrace TraceID
	zeroSpan  SpanID
)

// IsZero reports whether the ID is all zeros (invalid per the spec).
func (t TraceID) IsZero() bool { return t == zeroTrace }

// IsZero reports whether the ID is all zeros.
func (s SpanID) IsZero() bool { return s == zeroSpan }

// String returns lowercase hex.
func (t TraceID) String() string { return hex.EncodeToString(t[:]) }

// String returns lowercase hex.
func (s SpanID) String() string { return hex.EncodeToString(s[:]) }

func parseID(dst []byte, s string) error {
	if len(s) == hex.EncodedLen(len(dst)) {
		_, err := hex.Decode(dst, []byte(s))
		return err
	}
	// Fallback: strict proto3 JSON would base64 the bytes field.
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil || len(b) != len(dst) {
		return fmt.Errorf("id %q: not %d-byte hex or base64", s, len(dst))
	}
	copy(dst, b)
	return nil
}

// UnmarshalJSON accepts hex (spec) or base64 (strict proto3 JSON).
func (t *TraceID) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	if s == "" {
		*t = zeroTrace
		return nil
	}
	return parseID(t[:], s)
}

// MarshalJSON emits hex.
func (t TraceID) MarshalJSON() ([]byte, error) { return json.Marshal(t.String()) }

// UnmarshalJSON accepts hex (spec) or base64 (strict proto3 JSON).
func (s *SpanID) UnmarshalJSON(b []byte) error {
	var str string
	if err := json.Unmarshal(b, &str); err != nil {
		return err
	}
	if str == "" {
		*s = zeroSpan
		return nil
	}
	return parseID(s[:], str)
}

// MarshalJSON emits hex.
func (s SpanID) MarshalJSON() ([]byte, error) { return json.Marshal(s.String()) }

// Uint64 is a uint64 that decodes from a JSON string (proto3 mapping) or a
// bare number, and always encodes as a string.
type Uint64 uint64

// UnmarshalJSON implements tolerant decoding.
func (u *Uint64) UnmarshalJSON(b []byte) error {
	s := strings.Trim(string(b), `"`)
	if s == "" || s == "null" {
		*u = 0
		return nil
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return fmt.Errorf("uint64 %q: %w", s, err)
	}
	*u = Uint64(v)
	return nil
}

// MarshalJSON emits the proto3 JSON string form.
func (u Uint64) MarshalJSON() ([]byte, error) {
	return json.Marshal(strconv.FormatUint(uint64(u), 10))
}

// Int64 is an int64 with the same tolerant decoding as Uint64.
type Int64 int64

// UnmarshalJSON implements tolerant decoding.
func (i *Int64) UnmarshalJSON(b []byte) error {
	s := strings.Trim(string(b), `"`)
	if s == "" || s == "null" {
		*i = 0
		return nil
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return fmt.Errorf("int64 %q: %w", s, err)
	}
	*i = Int64(v)
	return nil
}

// MarshalJSON emits the proto3 JSON string form.
func (i Int64) MarshalJSON() ([]byte, error) {
	return json.Marshal(strconv.FormatInt(int64(i), 10))
}

// StatusCode is a span status code (0 unset, 1 ok, 2 error).
type StatusCode int32

// Status code values from the OTLP proto.
const (
	StatusUnset StatusCode = 0
	StatusOK    StatusCode = 1
	StatusError StatusCode = 2
)

var statusNames = map[string]StatusCode{
	"STATUS_CODE_UNSET": StatusUnset,
	"STATUS_CODE_OK":    StatusOK,
	"STATUS_CODE_ERROR": StatusError,
}

// UnmarshalJSON accepts the integer or the symbolic enum name.
func (c *StatusCode) UnmarshalJSON(b []byte) error {
	if len(b) > 0 && b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		v, ok := statusNames[s]
		if !ok {
			return fmt.Errorf("unknown status code %q", s)
		}
		*c = v
		return nil
	}
	var v int32
	if err := json.Unmarshal(b, &v); err != nil {
		return err
	}
	*c = StatusCode(v)
	return nil
}

// MarshalJSON emits the integer form.
func (c StatusCode) MarshalJSON() ([]byte, error) { return json.Marshal(int32(c)) }

// AnyValue is the OTLP attribute value union. Only the fields present are
// non-nil, mirroring the proto oneof.
type AnyValue struct {
	StringValue *string     `json:"stringValue,omitempty"`
	IntValue    *Int64      `json:"intValue,omitempty"`
	DoubleValue *float64    `json:"doubleValue,omitempty"`
	BoolValue   *bool       `json:"boolValue,omitempty"`
	BytesValue  *string     `json:"bytesValue,omitempty"`
	ArrayValue  *ArrayValue `json:"arrayValue,omitempty"`
}

// ArrayValue is a list-valued attribute.
type ArrayValue struct {
	Values []AnyValue `json:"values"`
}

// AsString renders the value for policy processing and storage.
func (v *AnyValue) AsString() string {
	switch {
	case v == nil:
		return ""
	case v.StringValue != nil:
		return *v.StringValue
	case v.IntValue != nil:
		return strconv.FormatInt(int64(*v.IntValue), 10)
	case v.DoubleValue != nil:
		return strconv.FormatFloat(*v.DoubleValue, 'g', -1, 64)
	case v.BoolValue != nil:
		return strconv.FormatBool(*v.BoolValue)
	default:
		return ""
	}
}

// Int returns the value as an int64 if it is integral. Token counts are
// specified as ints but some SDKs emit doubles; an integral double is
// accepted, anything else is not.
func (v *AnyValue) Int() (int64, bool) {
	switch {
	case v == nil:
		return 0, false
	case v.IntValue != nil:
		return int64(*v.IntValue), true
	case v.DoubleValue != nil:
		d := *v.DoubleValue
		if d == float64(int64(d)) {
			return int64(d), true
		}
		return 0, false
	case v.StringValue != nil:
		n, err := strconv.ParseInt(*v.StringValue, 10, 64)
		if err != nil {
			return 0, false
		}
		return n, true
	default:
		return 0, false
	}
}

// KeyValue is one attribute.
type KeyValue struct {
	Key   string   `json:"key"`
	Value AnyValue `json:"value"`
}

// Attrs is a helper for attribute lookup on a slice of KeyValue.
type Attrs []KeyValue

// Get returns the value for key, or nil.
func (a Attrs) Get(key string) *AnyValue {
	for i := range a {
		if a[i].Key == key {
			return &a[i].Value
		}
	}
	return nil
}

// Event is a span event.
type Event struct {
	TimeUnixNano Uint64 `json:"timeUnixNano,omitempty"`
	Name         string `json:"name"`
	Attributes   Attrs  `json:"attributes,omitempty"`
}

// Status is the span status.
type Status struct {
	Message string     `json:"message,omitempty"`
	Code    StatusCode `json:"code,omitempty"`
}

// Span is an OTLP span. Kind is kept as raw JSON: the pipeline never
// branches on it, so it round-trips whatever form the SDK sent.
type Span struct {
	TraceID           TraceID         `json:"traceId"`
	SpanID            SpanID          `json:"spanId"`
	ParentSpanID      SpanID          `json:"parentSpanId,omitempty"`
	Name              string          `json:"name"`
	Kind              json.RawMessage `json:"kind,omitempty"`
	StartTimeUnixNano Uint64          `json:"startTimeUnixNano"`
	EndTimeUnixNano   Uint64          `json:"endTimeUnixNano"`
	Attributes        Attrs           `json:"attributes,omitempty"`
	Events            []Event         `json:"events,omitempty"`
	Status            *Status         `json:"status,omitempty"`
}

// IsError reports whether the span carries an error status.
func (s *Span) IsError() bool { return s.Status != nil && s.Status.Code == StatusError }

// Scope identifies the instrumentation scope.
type Scope struct {
	Name    string `json:"name,omitempty"`
	Version string `json:"version,omitempty"`
}

// ScopeSpans groups spans by instrumentation scope. Spans are kept raw so the
// pipeline can account exact wire bytes per span before deciding whether to
// pay the full decode.
type ScopeSpans struct {
	Scope *Scope            `json:"scope,omitempty"`
	Spans []json.RawMessage `json:"spans"`
}

// Resource is the emitting entity, carrying tenant and service identity.
type Resource struct {
	Attributes Attrs `json:"attributes,omitempty"`
}

// ResourceSpans groups scope spans under one resource.
type ResourceSpans struct {
	Resource   Resource     `json:"resource,omitempty"`
	ScopeSpans []ScopeSpans `json:"scopeSpans"`
}

// ExportRequest is ExportTraceServiceRequest in JSON form.
type ExportRequest struct {
	ResourceSpans []ResourceSpans `json:"resourceSpans"`
}

// ExportResponse is ExportTraceServiceResponse. A missing/empty
// partialSuccess means full success per the OTLP spec.
type ExportResponse struct {
	PartialSuccess *PartialSuccess `json:"partialSuccess,omitempty"`
}

// PartialSuccess reports rejected spans.
type PartialSuccess struct {
	RejectedSpans Int64  `json:"rejectedSpans,omitempty"`
	ErrorMessage  string `json:"errorMessage,omitempty"`
}

// DecodedSpan pairs a parsed span with its exact wire size, the unit of
// storage-cost accounting.
type DecodedSpan struct {
	Span      *Span
	WireBytes int
}

// DecodeBatch parses an export request body and returns, per resource, the
// resource attributes and decoded spans. Spans that fail to decode are
// counted and skipped rather than failing the batch: OTLP partial success
// exists precisely so one malformed span cannot poison a 1000-span export.
func DecodeBatch(body []byte) (groups []ResourceGroup, rejected int, err error) {
	var req ExportRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, 0, fmt.Errorf("decode export request: %w", err)
	}
	for i := range req.ResourceSpans {
		rs := &req.ResourceSpans[i]
		g := ResourceGroup{Resource: rs.Resource.Attributes}
		for j := range rs.ScopeSpans {
			for _, raw := range rs.ScopeSpans[j].Spans {
				var sp Span
				if err := json.Unmarshal(raw, &sp); err != nil {
					rejected++
					continue
				}
				if sp.TraceID.IsZero() || sp.SpanID.IsZero() {
					rejected++
					continue
				}
				g.Spans = append(g.Spans, DecodedSpan{Span: &sp, WireBytes: len(raw)})
			}
		}
		if len(g.Spans) > 0 {
			groups = append(groups, g)
		}
	}
	return groups, rejected, nil
}

// ResourceGroup is the decoded unit the pipeline consumes.
type ResourceGroup struct {
	Resource Attrs
	Spans    []DecodedSpan
}
