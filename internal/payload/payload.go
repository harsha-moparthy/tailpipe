// Package payload applies per-tenant privacy policy to GenAI payload
// attributes (prompts and completions) before anything reaches disk.
//
// AI spans are fat: the payload is usually 10-100x the rest of the span, it
// is the most privacy-sensitive data in the whole telemetry stream, and it
// is the first thing to cut when storage burns. Policy is per tenant:
//
//	raw       store the payload verbatim
//	truncate  store the first N bytes (never splitting a UTF-8 rune) plus an
//	          explicit truncation marker with the elided byte count
//	hash      store sha256 + length; equal prompts stay groupable, content
//	          is gone
//	drop      store a redaction marker with the original length
//
// Every application is audited: per-tenant counters of payloads processed
// and bytes in/out per mode. The audit is what makes the policy checkable —
// the leak scanner in cmd/verify plants canary strings in protected tenants'
// prompts and greps the entire storage directory for them.
//
// Policy is applied AFTER the sampling decision, to kept traces only.
// Applying it at ingest would burn hashing CPU on the ~90% of spans that are
// about to be dropped; the payload never leaves the in-memory buffer before
// the decision, so nothing unpoliced touches disk either way.
package payload

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/harsha-moparthy/tailpipe/internal/otlp"
	"github.com/harsha-moparthy/tailpipe/internal/semconv"
)

// Mode is a payload handling mode.
type Mode string

// Modes.
const (
	Raw      Mode = "raw"
	Truncate Mode = "truncate"
	Hash     Mode = "hash"
	Drop     Mode = "drop"
)

// Policy is one tenant's payload policy.
type Policy struct {
	Mode Mode `json:"mode"`
	// TruncateBytes applies to Mode == Truncate.
	TruncateBytes int `json:"truncate_bytes,omitempty"`
}

// Validate rejects meaningless policies at config load.
func (p Policy) Validate() error {
	switch p.Mode {
	case Raw, Hash, Drop:
		return nil
	case Truncate:
		if p.TruncateBytes <= 0 {
			return fmt.Errorf("truncate policy requires truncate_bytes > 0")
		}
		return nil
	default:
		return fmt.Errorf("unknown payload mode %q", p.Mode)
	}
}

// Config maps tenant -> policy. The zero-value fallback is DROP, not raw:
// a tenant nobody thought about must not have prompts stored by default.
type Config struct {
	Tenants map[string]Policy `json:"tenants"`
	Default Policy            `json:"default"`
}

// Validate checks every policy.
func (c Config) Validate() error {
	if err := c.Default.Validate(); err != nil {
		return fmt.Errorf("default policy: %w", err)
	}
	for t, p := range c.Tenants {
		if err := p.Validate(); err != nil {
			return fmt.Errorf("tenant %q: %w", t, err)
		}
	}
	return nil
}

// For returns the policy for a tenant.
func (c Config) For(tenant string) Policy {
	if p, ok := c.Tenants[tenant]; ok {
		return p
	}
	if c.Default.Mode == "" {
		return Policy{Mode: Drop}
	}
	return c.Default
}

// AuditCell is the per-(tenant, mode) audit record.
type AuditCell struct {
	Payloads int64 `json:"payloads"`
	BytesIn  int64 `json:"bytes_in"`
	BytesOut int64 `json:"bytes_out"`
}

// Audit accumulates policy applications. Safe for concurrent use.
type Audit struct {
	mu    sync.Mutex
	cells map[string]map[Mode]*AuditCell
}

// NewAudit creates an empty audit.
func NewAudit() *Audit { return &Audit{cells: make(map[string]map[Mode]*AuditCell)} }

func (a *Audit) record(tenant string, mode Mode, in, out int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	m := a.cells[tenant]
	if m == nil {
		m = make(map[Mode]*AuditCell)
		a.cells[tenant] = m
	}
	c := m[mode]
	if c == nil {
		c = &AuditCell{}
		m[mode] = c
	}
	c.Payloads++
	c.BytesIn += int64(in)
	c.BytesOut += int64(out)
}

// Snapshot returns a copy of all cells.
func (a *Audit) Snapshot() map[string]map[Mode]AuditCell {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make(map[string]map[Mode]AuditCell, len(a.cells))
	for t, m := range a.cells {
		om := make(map[Mode]AuditCell, len(m))
		for mode, c := range m {
			om[mode] = *c
		}
		out[t] = om
	}
	return out
}

var payloadKeys = [...]string{semconv.AttrPrompt, semconv.AttrCompletion}

// Apply rewrites the payload attributes of one span in place per policy and
// records the audit. It returns the number of payload bytes removed.
func Apply(sp *otlp.Span, tenant string, pol Policy, audit *Audit) (removed int) {
	for i := range sp.Attributes {
		kv := &sp.Attributes[i]
		if !isPayloadKey(kv.Key) || kv.Value.StringValue == nil {
			continue
		}
		in := *kv.Value.StringValue
		out := Transform(in, pol)
		if out != in {
			kv.Value.StringValue = &out
		}
		audit.record(tenant, pol.Mode, len(in), len(out))
		removed += len(in) - len(out)
	}
	for e := range sp.Events {
		ev := &sp.Events[e]
		for i := range ev.Attributes {
			kv := &ev.Attributes[i]
			if !isPayloadKey(kv.Key) || kv.Value.StringValue == nil {
				continue
			}
			in := *kv.Value.StringValue
			out := Transform(in, pol)
			if out != in {
				kv.Value.StringValue = &out
			}
			audit.record(tenant, pol.Mode, len(in), len(out))
			removed += len(in) - len(out)
		}
	}
	return removed
}

func isPayloadKey(k string) bool {
	for _, pk := range payloadKeys {
		if k == pk {
			return true
		}
	}
	return false
}

// Transform applies a policy to one payload string.
func Transform(s string, pol Policy) string {
	switch pol.Mode {
	case Raw:
		return s
	case Truncate:
		if len(s) <= pol.TruncateBytes {
			return s
		}
		cut := pol.TruncateBytes
		// Never split a rune: back up to a boundary. A payload truncated
		// mid-rune is invalid UTF-8 that breaks downstream JSON consumers.
		for cut > 0 && !utf8.RuneStart(s[cut]) {
			cut--
		}
		return s[:cut] + fmt.Sprintf("…[truncated %d bytes]", len(s)-cut)
	case Hash:
		sum := sha256.Sum256([]byte(s))
		return "sha256:" + hex.EncodeToString(sum[:]) + ";len=" + itoa(len(s))
	case Drop:
		return "[redacted;len=" + itoa(len(s)) + "]"
	default:
		// Unreachable after Validate; fail closed anyway.
		return "[redacted]"
	}
}

func itoa(n int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%d", n)
	return b.String()
}
