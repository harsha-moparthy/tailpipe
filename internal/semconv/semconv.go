// Package semconv extracts the OpenTelemetry GenAI semantic-convention
// signals this pipeline runs on: model identity, token usage, and payload
// attributes, plus the resource-level tenant identity used for cost
// attribution and payload policy.
//
// Attribute names follow the stabilizing gen_ai.* conventions. Where the
// conventions moved (deprecated names still emitted by older SDKs), both
// spellings are read and the current one is preferred.
package semconv

import "github.com/harsha-moparthy/tailpipe/internal/otlp"

// Convention attribute keys.
const (
	AttrSystem       = "gen_ai.system"
	AttrOperation    = "gen_ai.operation.name"
	AttrRequestModel = "gen_ai.request.model"
	AttrRespModel    = "gen_ai.response.model"
	AttrInputTokens  = "gen_ai.usage.input_tokens"
	AttrOutputTokens = "gen_ai.usage.output_tokens"
	// Deprecated spellings (pre-1.27 conventions) still seen in the wild.
	attrPromptTokensOld     = "gen_ai.usage.prompt_tokens"
	attrCompletionTokensOld = "gen_ai.usage.completion_tokens"

	// Payload attributes. The conventions have moved payload capture between
	// events and attributes over time; this pipeline treats these two
	// attribute keys (and same-named event attributes) as payload.
	AttrPrompt     = "gen_ai.prompt"
	AttrCompletion = "gen_ai.completion"

	// Resource identity.
	AttrTenantID    = "tenant.id"
	AttrServiceName = "service.name"

	// App-level attribution used by the spend dashboards.
	AttrFeature = "app.feature"

	// Explicit sampling override: a truthy value forces the trace kept
	// (feedback-flagged traces, debug sessions).
	AttrSamplingPriority = "sampling.priority"
)

// GenAI is what the pipeline extracted from one span.
type GenAI struct {
	IsGenAI      bool
	System       string
	RequestModel string
	// Model is the billing model: response.model when present (that is what
	// the provider actually served and bills as), else request.model.
	Model        string
	InputTokens  int64
	OutputTokens int64
	Feature      string
	ForceKeep    bool
}

// Extract reads the GenAI signals from a span's attributes.
func Extract(sp *otlp.Span) GenAI {
	var g GenAI
	a := sp.Attributes
	if v := a.Get(AttrSystem); v != nil {
		g.System = v.AsString()
	}
	if v := a.Get(AttrRequestModel); v != nil {
		g.RequestModel = v.AsString()
	}
	g.Model = g.RequestModel
	if v := a.Get(AttrRespModel); v != nil && v.AsString() != "" {
		g.Model = v.AsString()
	}
	if v := a.Get(AttrInputTokens); v != nil {
		g.InputTokens, _ = v.Int()
	} else if v := a.Get(attrPromptTokensOld); v != nil {
		g.InputTokens, _ = v.Int()
	}
	if v := a.Get(AttrOutputTokens); v != nil {
		g.OutputTokens, _ = v.Int()
	} else if v := a.Get(attrCompletionTokensOld); v != nil {
		g.OutputTokens, _ = v.Int()
	}
	if v := a.Get(AttrFeature); v != nil {
		g.Feature = v.AsString()
	}
	if v := a.Get(AttrSamplingPriority); v != nil {
		if n, ok := v.Int(); ok && n > 0 {
			g.ForceKeep = true
		}
	}
	// A span is a GenAI span if it names a system or a model. Token counts
	// alone do not qualify: unrelated instrumentation reuses count-like names.
	g.IsGenAI = g.System != "" || g.Model != ""
	return g
}

// Tenant returns the tenant identity from resource attributes, or "" if the
// resource carries none. The pipeline maps "" to a quarantine tenant rather
// than dropping: unattributed spend hidden by the pipeline is exactly the
// kind of silent hole reconciliation exists to catch.
func Tenant(res otlp.Attrs) string {
	if v := res.Get(AttrTenantID); v != nil {
		return v.AsString()
	}
	return ""
}

// Service returns service.name from resource attributes.
func Service(res otlp.Attrs) string {
	if v := res.Get(AttrServiceName); v != nil {
		return v.AsString()
	}
	return ""
}
