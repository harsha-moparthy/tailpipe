package pricing

import "testing"

func TestCost(t *testing.T) {
	tab, err := Load(map[string]ModelPriceConfig{
		"m": {InputPerMTok: "0.40", OutputPerMTok: "1.60"},
	})
	if err != nil {
		t.Fatal(err)
	}
	c, ok, err := tab.Cost("m", 1000, 500)
	if err != nil || !ok {
		t.Fatal(err, ok)
	}
	// 1000 * 400000 + 500 * 1600000 picodollars
	if int64(c) != 1000*400_000+500*1_600_000 {
		t.Fatalf("cost %d", c)
	}
	if _, ok, _ := tab.Cost("unknown", 1, 1); ok {
		t.Fatal("unknown model must report ok=false, not invent a price")
	}
}

func TestLoadRejectsInexact(t *testing.T) {
	_, err := Load(map[string]ModelPriceConfig{
		"m": {InputPerMTok: "0.0000001", OutputPerMTok: "1"},
	})
	if err == nil {
		t.Fatal("sub-picodollar-per-token price must fail at load")
	}
}
