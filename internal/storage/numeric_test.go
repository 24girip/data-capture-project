package storage

import (
	"testing"

	"github.com/shopspring/decimal"
)

func TestToPGNumeric(t *testing.T) {
	cases := []string{
		"0",
		"125.4610",
		"31700200800.00",
		"51757588900",
		"100.5",
	}
	for _, raw := range cases {
		d, err := decimal.NewFromString(raw)
		if err != nil {
			t.Fatalf("NewFromString(%q): %v", raw, err)
		}
		n, err := toPGNumeric(d)
		if err != nil {
			t.Fatalf("toPGNumeric(%q): %v", raw, err)
		}
		if !n.Valid || n.Int == nil {
			t.Fatalf("toPGNumeric(%q) invalid: %+v", raw, n)
		}
	}
}
