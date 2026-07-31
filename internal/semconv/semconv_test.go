package semconv

import (
	"testing"

	"github.com/harsha-moparthy/tailpipe/internal/otlp"
)

func strv(s string) otlp.AnyValue { return otlp.AnyValue{StringValue: &s} }
func intv(n int64) otlp.AnyValue  { i := otlp.Int64(n); return otlp.AnyValue{IntValue: &i} }

func TestExtractPrefersResponseModel(t *testing.T) {
	sp := &otlp.Span{Attributes: otlp.Attrs{
		{Key: AttrSystem, Value: strv("openai")},
		{Key: AttrRequestModel, Value: strv("gpt-4.1")},
		{Key: AttrRespModel, Value: strv("gpt-4.1-2026-01-01")},
		{Key: AttrInputTokens, Value: intv(10)},
		{Key: AttrOutputTokens, Value: intv(20)},
	}}
	g := Extract(sp)
	if !g.IsGenAI || g.Model != "gpt-4.1-2026-01-01" || g.InputTokens != 10 || g.OutputTokens != 20 {
		t.Fatalf("%+v", g)
	}
}

// Older SDKs still emit the pre-1.27 token attribute names; both must count.
func TestExtractDeprecatedTokenNames(t *testing.T) {
	sp := &otlp.Span{Attributes: otlp.Attrs{
		{Key: AttrSystem, Value: strv("openai")},
		{Key: "gen_ai.usage.prompt_tokens", Value: intv(7)},
		{Key: "gen_ai.usage.completion_tokens", Value: intv(3)},
	}}
	g := Extract(sp)
	if g.InputTokens != 7 || g.OutputTokens != 3 {
		t.Fatalf("%+v", g)
	}
}

func TestSamplingPriorityForcesKeep(t *testing.T) {
	sp := &otlp.Span{Attributes: otlp.Attrs{
		{Key: AttrSamplingPriority, Value: intv(1)},
	}}
	if g := Extract(sp); !g.ForceKeep {
		t.Fatal("sampling.priority=1 must force keep")
	}
	if g := Extract(sp); g.IsGenAI {
		t.Fatal("priority alone does not make a span GenAI")
	}
}

func TestTokenCountsAloneNotGenAI(t *testing.T) {
	sp := &otlp.Span{Attributes: otlp.Attrs{
		{Key: AttrInputTokens, Value: intv(10)},
	}}
	if g := Extract(sp); g.IsGenAI {
		t.Fatal("token counts without system/model must not classify as GenAI")
	}
}
