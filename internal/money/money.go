// Package money implements exact monetary arithmetic for AI spend accounting.
//
// Every monetary value is an int64 count of picodollars (10^-12 USD), never a
// float64. The unit is chosen so that every realistic model list price —
// quoted in dollars per million tokens — divides to an exact integer number of
// picodollars per token. A price that would not divide exactly is rejected at
// parse time rather than silently rounded; that is what lets the rest of the
// codebase (and the reconciliation verifier) treat cost arithmetic as exact
// and demand equality to the picodollar instead of hiding drift behind an
// epsilon.
package money

import (
	"errors"
	"fmt"
	"math"
	"strings"
)

// Pico is a quantity of picodollars (10^-12 USD).
type Pico int64

// PicoPerDollar is the number of picodollars in one dollar.
const PicoPerDollar = 1_000_000_000_000

// String renders a Pico as a dollar amount with full precision and no
// rounding, e.g. 1500000 -> "$0.0000015".
func (p Pico) String() string {
	neg := p < 0
	v := int64(p)
	if neg {
		v = -v
	}
	whole := v / PicoPerDollar
	frac := v % PicoPerDollar
	s := fmt.Sprintf("$%d.%012d", whole, frac)
	// Trim trailing zeros but keep at least two decimals for readability.
	s = strings.TrimRight(s, "0")
	if strings.HasSuffix(s, ".") {
		s += "00"
	}
	if neg {
		s = "-" + s
	}
	return s
}

// ErrInexact is returned when a price string cannot be represented as an
// exact integer number of picodollars per token.
var ErrInexact = errors.New("price does not divide to an exact picodollar-per-token amount")

// PerTokenFromPerMTok parses a decimal dollar amount per million tokens
// (e.g. "0.15") and returns the exact per-token price in picodollars.
//
// dollars/Mtok * 10^12 pico/dollar / 10^6 tok/Mtok = dollars * 10^6 pico/tok,
// so the price is exact iff the decimal has at most six fractional digits.
func PerTokenFromPerMTok(s string) (Pico, error) {
	s = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(s), "$"))
	if s == "" {
		return 0, errors.New("empty price")
	}
	whole, frac := s, ""
	if i := strings.IndexByte(s, '.'); i >= 0 {
		whole, frac = s[:i], s[i+1:]
	}
	if whole == "" {
		whole = "0"
	}
	for _, part := range [2]string{whole, frac} {
		for _, c := range part {
			if c < '0' || c > '9' {
				return 0, fmt.Errorf("bad price %q: non-digit %q", s, c)
			}
		}
	}
	if len(strings.TrimRight(frac, "0")) > 6 {
		return 0, fmt.Errorf("%w: %q has more than 6 significant decimals", ErrInexact, s)
	}
	frac = strings.TrimRight(frac, "0")
	// value in pico/tok = whole*1e6 + frac scaled to 1e6.
	var v int64
	for _, c := range whole {
		d := int64(c - '0')
		if v > (math.MaxInt64-d)/10 {
			return 0, fmt.Errorf("price %q overflows", s)
		}
		v = v*10 + d
	}
	if v > math.MaxInt64/1_000_000 {
		return 0, fmt.Errorf("price %q overflows", s)
	}
	v *= 1_000_000
	scale := int64(100_000)
	for _, c := range frac {
		v += int64(c-'0') * scale
		scale /= 10
	}
	return Pico(v), nil
}

// MulTokens multiplies a per-token price by a token count with an explicit
// overflow check. An overflow here would silently corrupt a tenant's bill,
// so it is an error, not a wrap.
func MulTokens(perTok Pico, tokens int64) (Pico, error) {
	if tokens < 0 || perTok < 0 {
		return 0, fmt.Errorf("negative operand: perTok=%d tokens=%d", perTok, tokens)
	}
	if perTok == 0 || tokens == 0 {
		return 0, nil
	}
	if int64(perTok) > math.MaxInt64/tokens {
		return 0, fmt.Errorf("cost overflow: %d pico/tok * %d tokens", perTok, tokens)
	}
	return Pico(int64(perTok) * tokens), nil
}

// Add sums two Pico values with an overflow check.
func Add(a, b Pico) (Pico, error) {
	if b > 0 && a > math.MaxInt64-b {
		return 0, fmt.Errorf("cost overflow: %d + %d", a, b)
	}
	if b < 0 && a < math.MinInt64-b {
		return 0, fmt.Errorf("cost underflow: %d + %d", a, b)
	}
	return a + b, nil
}

// ParseUSD parses a decimal dollar string (e.g. "0.05") to picodollars,
// exactly. At most 12 fractional digits are representable.
func ParseUSD(s string) (Pico, error) {
	s = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(s), "$"))
	if s == "" {
		return 0, errors.New("empty amount")
	}
	whole, frac := s, ""
	if i := strings.IndexByte(s, '.'); i >= 0 {
		whole, frac = s[:i], s[i+1:]
	}
	if whole == "" {
		whole = "0"
	}
	for _, part := range [2]string{whole, frac} {
		for _, c := range part {
			if c < '0' || c > '9' {
				return 0, fmt.Errorf("bad amount %q: non-digit %q", s, c)
			}
		}
	}
	if len(strings.TrimRight(frac, "0")) > 12 {
		return 0, fmt.Errorf("%w: %q has more than 12 decimals", ErrInexact, s)
	}
	frac = strings.TrimRight(frac, "0")
	var v int64
	for _, c := range whole {
		d := int64(c - '0')
		if v > (math.MaxInt64-d)/10 {
			return 0, fmt.Errorf("amount %q overflows", s)
		}
		v = v*10 + d
	}
	if v > math.MaxInt64/PicoPerDollar {
		return 0, fmt.Errorf("amount %q overflows", s)
	}
	v *= PicoPerDollar
	scale := int64(PicoPerDollar / 10)
	for _, c := range frac {
		v += int64(c-'0') * scale
		scale /= 10
	}
	return Pico(v), nil
}
