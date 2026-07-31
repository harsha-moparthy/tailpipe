package money

import "testing"

func TestPerTokenFromPerMTok(t *testing.T) {
	cases := []struct {
		in   string
		want Pico
		ok   bool
	}{
		{"0.15", 150_000, true},
		{"$0.15", 150_000, true},
		{"2.00", 2_000_000, true},
		{"0.000001", 1, true},
		{"0.0000015", 0, false}, // half a picodollar per token: rejected, not rounded
		{"15", 15_000_000, true},
		{"0.590000", 590_000, true}, // trailing zeros are not "significant decimals"
		{"", 0, false},
		{"1.2e3", 0, false},
		{"-1", 0, false},
	}
	for _, c := range cases {
		got, err := PerTokenFromPerMTok(c.in)
		if c.ok && (err != nil || got != c.want) {
			t.Errorf("%q: got %d, %v; want %d", c.in, got, err, c.want)
		}
		if !c.ok && err == nil {
			t.Errorf("%q: want error, got %d", c.in, got)
		}
	}
}

func TestParseUSD(t *testing.T) {
	got, err := ParseUSD("0.05")
	if err != nil || got != 50_000_000_000 {
		t.Fatalf("0.05 -> %d, %v", got, err)
	}
	if _, err := ParseUSD("0.0000000000005"); err == nil {
		t.Fatal("sub-picodollar amount must be rejected")
	}
}

func TestMulTokensOverflow(t *testing.T) {
	if _, err := MulTokens(Pico(1<<40), 1<<40); err == nil {
		t.Fatal("overflow must error, not wrap: a wrapped bill is a corrupted bill")
	}
	got, err := MulTokens(150_000, 1_000_000)
	if err != nil || got != 150_000_000_000 {
		t.Fatalf("got %d, %v", got, err)
	}
}

func TestString(t *testing.T) {
	if s := Pico(150_000).String(); s != "$0.00000015" {
		t.Fatalf("got %s", s)
	}
	if s := Pico(2 * PicoPerDollar).String(); s != "$2.00" {
		t.Fatalf("got %s", s)
	}
}
