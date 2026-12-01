package normalizer

import (
	"errors"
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
				{"price": "124", "volume": "500000", "que_num": "12"},
				{"price": 125, "volume": 850000, "que_num": 25},
				{"price": "0", "volume": "0", "que_num": "0"}
			],
			"offer": [
				{"price": "127", "volume": "620000", "que_num": "18"},
				{"price": 126, "volume": 410000, "que_num": "9"}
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
	if snap.TotalBidFreq != 37 || snap.TotalAskFreq != 27 {
		t.Fatalf("total freqs = (%d, %d), want (37, 27)", snap.TotalBidFreq, snap.TotalAskFreq)
	}
	if len(snap.Levels) != 4 {
		t.Fatalf("len(Levels) = %d, want 4", len(snap.Levels))
	}

	// Best bid (highest price = 125) must be rank 1 with shares/100 converted to lots.
	if snap.Levels[0].Side != domain.SideBid || snap.Levels[0].LevelRank != 1 || !snap.Levels[0].Price.Equal(decimal.NewFromInt(125)) || snap.Levels[0].VolumeLot != 8500 {
		t.Fatalf("unexpected best bid: %+v", snap.Levels[0])
	}
	if snap.Levels[1].Side != domain.SideBid || snap.Levels[1].LevelRank != 2 || !snap.Levels[1].Price.Equal(decimal.NewFromInt(124)) || snap.Levels[1].VolumeLot != 5000 {
		t.Fatalf("unexpected second bid: %+v", snap.Levels[1])
	}

	// Best ask (lowest price = 126) must be rank 1.
	if snap.Levels[2].Side != domain.SideAsk || snap.Levels[2].LevelRank != 1 || !snap.Levels[2].Price.Equal(decimal.NewFromInt(126)) || snap.Levels[2].VolumeLot != 4100 {
		t.Fatalf("unexpected best ask: %+v", snap.Levels[2])
	}
	if snap.Levels[3].Side != domain.SideAsk || snap.Levels[3].LevelRank != 2 || !snap.Levels[3].Price.Equal(decimal.NewFromInt(127)) || snap.Levels[3].VolumeLot != 6200 {
		t.Fatalf("unexpected second ask: %+v", snap.Levels[3])
	}
}

func TestNormalizeOrderBookLiveMetadataAndSoftThrottle(t *testing.T) {
	livePayload := []byte(`{
		"message": "Successfully get company orderbook",
		"data": {
			"symbol": "BBCA",
			"lastprice": 6075,
			"previous": 5950,
			"open": 6050,
			"high": 6075,
			"low": 5950,
			"average": 6037,
			"volume": 143138800,
			"value": 864127680000,
			"frequency": 33979,
			"fbuy": 730537955000,
			"fsell": 310052765000,
			"ara": {"value": "7,275", "visible": true},
			"arb": {"value": "5,650", "visible": true},
			"total_bid_offer": {
				"bid": {"raw_lot": "36757300", "raw_freq": "5979"},
				"offer": {"raw_lot": "91023100", "raw_freq": "12374"}
			},
			"iepiev": {
				"iep": {"raw": 6075, "formatted": "6,075"},
				"iev": {"raw": 25004, "formatted": "25,004"}
			},
			"bid": [{"price": "6025", "que_num": "116", "volume": "2642400"}],
			"offer": [{"price": "6050", "que_num": "1088", "volume": "10183300"}]
		}
	}`)

	now := time.Date(2026, 12, 1, 8, 30, 0, 0, time.UTC)
	snap, err := NormalizeOrderBook(livePayload, "BBCA", now)
	if err != nil {
		t.Fatalf("NormalizeOrderBook live error: %v", err)
	}
	if !snap.OpenPrice.Equal(decimal.NewFromInt(6050)) ||
		!snap.HighPrice.Equal(decimal.NewFromInt(6075)) ||
		!snap.LowPrice.Equal(decimal.NewFromInt(5950)) ||
		!snap.AvgPrice.Equal(decimal.NewFromInt(6037)) ||
		!snap.ARAPrice.Equal(decimal.NewFromInt(7275)) ||
		!snap.ARBPrice.Equal(decimal.NewFromInt(5650)) ||
		!snap.IEP.Equal(decimal.NewFromInt(6075)) {
		t.Fatalf("unexpected quote prices: %+v", snap)
	}
	if snap.VolumeLot != 1431388 || snap.Freq != 33979 || snap.IEV != 25004 {
		t.Fatalf("unexpected vol/freq/iev: vol=%d freq=%d iev=%d", snap.VolumeLot, snap.Freq, snap.IEV)
	}
	if !snap.ValueIDR.Equal(decimal.NewFromInt(864127680000)) ||
		!snap.ForeignBuy.Equal(decimal.NewFromInt(730537955000)) ||
		!snap.ForeignSell.Equal(decimal.NewFromInt(310052765000)) {
		t.Fatalf("unexpected IDR totals: val=%s fbuy=%s fsell=%s", snap.ValueIDR, snap.ForeignBuy, snap.ForeignSell)
	}
	if snap.TotalBidLot != 367573 || snap.TotalAskLot != 910231 || snap.TotalBidFreq != 5979 || snap.TotalAskFreq != 12374 {
		t.Fatalf("unexpected total_bid_offer: bid=%d/%d ask=%d/%d",
			snap.TotalBidLot, snap.TotalBidFreq, snap.TotalAskLot, snap.TotalAskFreq)
	}

	throttled := []byte(`{"message":"ok","data":{"symbol":"","lastprice":"","bid":[],"offer":[]}}`)
	if _, err := NormalizeOrderBook(throttled, "BBCA", now); !errors.Is(err, domain.ErrRateLimited) {
		t.Fatalf("expected domain.ErrRateLimited for soft-throttled blank payload, got %v", err)
	}
}

func TestNormalizeOrderBookMalformedPrice(t *testing.T) {
	payload := []byte(`{"data":{"symbol":"BBCA","lastprice":"9000","bid":[{"price":"abc","volume":"1000"}]}}`)
	if _, err := NormalizeOrderBook(payload, "BBCA", time.Now()); err == nil {
		t.Fatal("expected error for malformed price, got nil")
	}
}
