// Package pricing maps model names to exact per-token prices.
//
// Prices are configured in dollars per million tokens (how every provider
// quotes them) and converted once, at load, to integer picodollars per token.
// A price that does not convert exactly is a configuration error, not a
// rounding opportunity — see internal/money.
package pricing

import (
	"fmt"
	"sort"

	"github.com/harsha-moparthy/tailpipe/internal/money"
)

// ModelPriceConfig is the JSON form: dollars per million tokens as strings,
// because a float64 in a config file has already lost the game.
type ModelPriceConfig struct {
	InputPerMTok  string `json:"input_per_mtok"`
	OutputPerMTok string `json:"output_per_mtok"`
}

// Price is the exact per-token price for one model.
type Price struct {
	InputPerTok  money.Pico
	OutputPerTok money.Pico
}

// Table resolves model -> price. Immutable after Load.
type Table struct {
	prices map[string]Price
}

// Load validates and converts a price config. Unknown models at runtime are
// handled by Cost, not here.
func Load(cfg map[string]ModelPriceConfig) (*Table, error) {
	t := &Table{prices: make(map[string]Price, len(cfg))}
	for model, mp := range cfg {
		in, err := money.PerTokenFromPerMTok(mp.InputPerMTok)
		if err != nil {
			return nil, fmt.Errorf("model %q input price: %w", model, err)
		}
		out, err := money.PerTokenFromPerMTok(mp.OutputPerMTok)
		if err != nil {
			return nil, fmt.Errorf("model %q output price: %w", model, err)
		}
		t.prices[model] = Price{InputPerTok: in, OutputPerTok: out}
	}
	return t, nil
}

// Models returns the configured model names, sorted.
func (t *Table) Models() []string {
	out := make([]string, 0, len(t.prices))
	for m := range t.prices {
		out = append(out, m)
	}
	sort.Strings(out)
	return out
}

// Cost computes the exact cost of a call. Unknown models cost zero and are
// reported via ok=false so the pipeline can count them; inventing a price
// would corrupt reconciliation, and dropping the span would hide usage.
func (t *Table) Cost(model string, inputTok, outputTok int64) (c money.Pico, ok bool, err error) {
	p, ok := t.prices[model]
	if !ok {
		return 0, false, nil
	}
	ci, err := money.MulTokens(p.InputPerTok, inputTok)
	if err != nil {
		return 0, true, err
	}
	co, err := money.MulTokens(p.OutputPerTok, outputTok)
	if err != nil {
		return 0, true, err
	}
	c, err = money.Add(ci, co)
	return c, true, err
}
