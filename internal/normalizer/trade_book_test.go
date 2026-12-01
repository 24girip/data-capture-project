package normalizer

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/shopspring/decimal"

	"stockbit-capture/internal/domain"
)

func TestNormalizeTradeBookBUMIFixture(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "testdata", "trade_book_bumi_sample.json"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}

	levels, err := NormalizeTradeBook(raw, TradeBookOptions{FallbackTicker: "bumi"})
	if err != nil {
		t.Fatalf("NormalizeTradeBook error: %v", err)
	}
	if len(levels) != 2 {
		t.Fatalf("len(levels) = %d, want 2", len(levels))
	}

	wantDate := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	l0 := levels[0]
	if l0.Ticker != "BUMI" || !l0.TradeDate.Equal(wantDate) {
		t.Fatalf("unexpected identity: %+v", l0)
	}
	if !l0.Price.Equal(decimal.NewFromInt(151)) || !l0.PrevClose.Equal(decimal.NewFromInt(141)) {
		t.Fatalf("price/prevClose = %s / %s", l0.Price, l0.PrevClose)
	}
	if !l0.BuyLot.Equal(decimal.NewFromInt(686670)) || l0.BuyFreq != 1021 || !l0.SellLot.IsZero() {
		t.Fatalf("unexpected l0 buy/sell: %+v", l0)
	}
	if !l0.TotalValue.Equal(decimal.NewFromInt(10368717000)) {
		t.Fatalf("l0.TotalValue = %s, want 10368717000", l0.TotalValue)
	}

	l1 := levels[1]
	wantTotVal := decimal.NewFromInt(1800000000 + 1200000000 + 150000000 + 75000000)
	if !l1.TotalValue.Equal(wantTotVal) || l1.TotalFreq != 370 || !l1.PreOpenLot.Equal(decimal.NewFromInt(10000)) {
		t.Fatalf("unexpected l1 totals/pre_open: %+v", l1)
	}
}

func TestNormalizeTradeBookCommaPriceZeroTradeAndSoftThrottle(t *testing.T) {
	commaPayload := []byte(`{"data":{"date":"2026-11-30","previous_price":6000,"book":[{"price":"6,150","buy":{"lot":"12,342","frequency":"417","value_raw":7590330000},"sell":{"lot":"0.5","frequency":"1","value_raw":307500},"pre_open":{"lot":"-","frequency":"-","value_raw":0},"post_close":{"lot":"-","frequency":"-","value_raw":0},"total":{"lot":"-","frequency":"-","value_raw":0}}]}}`)
	levels, err := NormalizeTradeBook(commaPayload, TradeBookOptions{FallbackTicker: "BBCA"})
	if err != nil {
		t.Fatalf("comma payload error: %v", err)
	}
	if len(levels) != 1 || !levels[0].Price.Equal(decimal.NewFromInt(6150)) || !levels[0].SellLot.Equal(decimal.RequireFromString("0.5")) || levels[0].TotalFreq != 418 {
		t.Fatalf("unexpected comma level: %+v", levels)
	}

	zeroPayload := []byte(`{"message":"Successfully loaded tradebook data","data":{"book":[],"date":"2026-11-30","previous_price":30}}`)
	levels, err = NormalizeTradeBook(zeroPayload, TradeBookOptions{FallbackTicker: "ABBA"})
	if err != nil || len(levels) != 0 {
		t.Fatalf("zero trade book got (%d, %v), want (0, nil)", len(levels), err)
	}

	softThrottlePayload := []byte(`{"message":"Successfully loaded tradebook data","data":{"book":[],"date":""}}`)
	if _, err := NormalizeTradeBook(softThrottlePayload, TradeBookOptions{FallbackTicker: "BBCA"}); !errors.Is(err, domain.ErrRateLimited) {
		t.Fatalf("blank-date trade book err = %v, want domain.ErrRateLimited", err)
	}
}
