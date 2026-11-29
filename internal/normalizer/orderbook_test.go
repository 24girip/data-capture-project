package normalizer

import (
	"testing"
	"time"

	"github.com/shopspring/decimal"

	"stockbit-capture/internal/domain"
)

func TestNormalizeOrderBookStringAndNumericValues(t *testing.T) {
	payload := []byte(`{
		"data": {
			"symbol": "BUMI",
			"lastprice": 126,
			"previous": "124",
			"bid": [
				{"price": "124", "volume": "5000", "que_num": "12"},
				{"price": 125, "volume": 8500, "que_num": 25},
				{"price": "0", "volume": "0", "que_num": "0"}
			],
			"offer": [
				{"price": "127", "volume": "6200", "que_num": "18"},
				{"price": 126, "volume": 4100, "que_num": "9"}
			]
		}
	}`)

	now := time.Date(2026, 11, 24, 3, 30, 0, 0, time.UTC) // 10:30 WIB on 2026-11-24
	snap, err := NormalizeOrderBook(payload, "BUMI", now)
	if err != nil {
		t.Fatalf("NormalizeOrderBook error: %v", err)
	}

	if snap.Ticker != "BUMI" {
		t.Fatalf("Ticker = %s, want BUMI", snap.Ticker)
	}
	if !snap.LastPrice.Equal(decimal.NewFromInt(126)) || !snap.PrevClose.Equal(decimal.NewFromInt(124)) {
		t.Fatalf("unexpected prices: last=%s prev=%s", snap.LastPrice, snap.PrevClose)
	}
	if snap.TotalBidLot != 13500 || snap.TotalAskLot != 10300 {
		t.Fatalf("totals = (%d, %d), want (13500, 10300)", snap.TotalBidLot, snap.TotalAskLot)
	}
	if len(snap.Levels) != 4 {
		t.Fatalf("len(Levels) = %d, want 4", len(snap.Levels))
	}

	// Best bid (highest price = 125) must be rank 1.
	if snap.Levels[0].Side != domain.SideBid || snap.Levels[0].LevelRank != 1 || !snap.Levels[0].Price.Equal(decimal.NewFromInt(125)) {
		t.Fatalf("unexpected best bid: %+v", snap.Levels[0])
	}
	if snap.Levels[1].Side != domain.SideBid || snap.Levels[1].LevelRank != 2 || !snap.Levels[1].Price.Equal(decimal.NewFromInt(124)) {
		t.Fatalf("unexpected second bid: %+v", snap.Levels[1])
	}

	// Best ask (lowest price = 126) must be rank 1.
	if snap.Levels[2].Side != domain.SideAsk || snap.Levels[2].LevelRank != 1 || !snap.Levels[2].Price.Equal(decimal.NewFromInt(126)) {
		t.Fatalf("unexpected best ask: %+v", snap.Levels[2])
	}
	if snap.Levels[3].Side != domain.SideAsk || snap.Levels[3].LevelRank != 2 || !snap.Levels[3].Price.Equal(decimal.NewFromInt(127)) {
		t.Fatalf("unexpected second ask: %+v", snap.Levels[3])
	}
}

func TestNormalizeOrderBookMalformedPrice(t *testing.T) {
	payload := []byte(`{"data":{"symbol":"BBCA","lastprice":"9000","bid":[{"price":"abc","volume":"10"}]}}`)
	if _, err := NormalizeOrderBook(payload, "BBCA", time.Now()); err == nil {
		t.Fatal("expected error for malformed price, got nil")
	}
}
