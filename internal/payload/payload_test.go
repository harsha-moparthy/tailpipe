package payload

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/harsha-moparthy/tailpipe/internal/otlp"
	"github.com/harsha-moparthy/tailpipe/internal/semconv"
)

func TestTruncateNeverSplitsRune(t *testing.T) {
	// Multibyte content positioned so a naive byte cut lands mid-rune.
	s := "ab" + strings.Repeat("é", 100) // é is 2 bytes
	for n := 3; n < 12; n++ {
		out := Transform(s, Policy{Mode: Truncate, TruncateBytes: n})
		if !utf8.ValidString(out) {
			t.Fatalf("cut at %d produced invalid UTF-8: %q", n, out)
		}
		if !strings.Contains(out, "…[truncated") {
			t.Fatalf("missing truncation marker: %q", out)
		}
	}
}

func TestTruncateShortPayloadUntouched(t *testing.T) {
	if got := Transform("short", Policy{Mode: Truncate, TruncateBytes: 100}); got != "short" {
		t.Fatalf("got %q", got)
	}
}

func TestHashRemovesContentKeepsGroupability(t *testing.T) {
	a := Transform("secret prompt", Policy{Mode: Hash})
	b := Transform("secret prompt", Policy{Mode: Hash})
	c := Transform("different prompt", Policy{Mode: Hash})
	if a != b {
		t.Fatal("equal payloads must hash equal (grouping)")
	}
	if a == c {
		t.Fatal("different payloads must hash different")
	}
	if strings.Contains(a, "secret") {
		t.Fatal("content leaked through hash mode")
	}
	if !strings.Contains(a, "len=13") {
		t.Fatalf("length lost: %q", a)
	}
}

func TestDropRemovesContent(t *testing.T) {
	out := Transform("the launch codes", Policy{Mode: Drop})
	if strings.Contains(out, "launch") {
		t.Fatal("content leaked through drop mode")
	}
}

func TestDefaultPolicyIsDrop(t *testing.T) {
	// The zero-config tenant must get DROP: privacy is the default, capture
	// is the opt-in.
	var c Config
	if got := c.For("nobody-configured-me"); got.Mode != Drop {
		t.Fatalf("default policy is %q, want drop", got.Mode)
	}
}

func TestApplyRewritesAttributesAndEventsAndAudits(t *testing.T) {
	pad := strings.Repeat("filler ", 40)
	prompt, completion, evPayload := "CANARY-A "+pad, "CANARY-B "+pad, "CANARY-C "+pad
	sp := &otlp.Span{
		Attributes: otlp.Attrs{
			{Key: semconv.AttrPrompt, Value: otlp.AnyValue{StringValue: &prompt}},
			{Key: semconv.AttrCompletion, Value: otlp.AnyValue{StringValue: &completion}},
		},
		Events: []otlp.Event{{
			Name: "gen_ai.content.prompt",
			Attributes: otlp.Attrs{
				{Key: semconv.AttrPrompt, Value: otlp.AnyValue{StringValue: &evPayload}},
			},
		}},
	}
	audit := NewAudit()
	Apply(sp, "acme", Policy{Mode: Drop}, audit)
	for _, kv := range sp.Attributes {
		if strings.Contains(*kv.Value.StringValue, "CANARY") {
			t.Fatalf("attribute payload leaked: %q", *kv.Value.StringValue)
		}
	}
	if strings.Contains(*sp.Events[0].Attributes[0].Value.StringValue, "CANARY") {
		t.Fatal("event payload leaked")
	}
	cells := audit.Snapshot()["acme"][Drop]
	if cells.Payloads != 3 || cells.BytesIn == 0 {
		t.Fatalf("audit wrong: %+v", cells)
	}
	if cells.BytesOut >= cells.BytesIn {
		t.Fatalf("drop mode must shrink bytes: %+v", cells)
	}
}

func TestValidateRejectsNonsense(t *testing.T) {
	if err := (Policy{Mode: Truncate}).Validate(); err == nil {
		t.Fatal("truncate without size must be rejected at load")
	}
	if err := (Policy{Mode: "shred"}).Validate(); err == nil {
		t.Fatal("unknown mode must be rejected at load")
	}
}
