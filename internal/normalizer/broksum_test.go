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

func TestNormalizeBroksumBUMIFixture(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "testdata", "broksum_bumi_sample.json"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}

	rows, err := NormalizeBroksum(raw, BroksumOptions{
		TransactionType: "TRANSACTION_TYPE_NET",
		MarketBoard:     "MARKET_BOARD_REGULER",
		InvestorType:    "INVESTOR_TYPE_ALL",
	})
	if err != nil {
		t.Fatalf("NormalizeBroksum error: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("len(rows) = %d, want 2", len(rows))
	}

	wantDate := time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC)

	buy := rows[0]
	if buy.Side != domain.SideBuy || buy.BrokerCode != "AK" || buy.Ticker != "BUMI" {
		t.Fatalf("unexpected buy identity: %+v", buy)
	}
	if !buy.TradeDate.Equal(wantDate) {
		t.Fatalf("buy.TradeDate = %v, want %v", buy.TradeDate, wantDate)
	}
	if buy.BrokerType != "Asing" {
		t.Fatalf("buy.BrokerType = %q, want Asing", buy.BrokerType)
	}
	if buy.Lot != 2452322 {
		t.Fatalf("buy.Lot = %d, want 2452322", buy.Lot)
	}
	if buy.GrossShares != 410003800 {
		t.Fatalf("buy.GrossShares = %d, want 410003800", buy.GrossShares)
	}
	if !buy.Value.Equal(decimal.RequireFromString("31700200800.00")) {
		t.Fatalf("buy.Value = %s, want 31700200800.00", buy.Value.StringFixed(2))
	}
	if !buy.GrossValue.Equal(decimal.RequireFromString("51757588900.00")) {
		t.Fatalf("buy.GrossValue = %s, want 51757588900.00", buy.GrossValue.StringFixed(2))
	}
	if !buy.AvgPrice.Equal(decimal.RequireFromString("126.2369")) {
		t.Fatalf("buy.AvgPrice = %s, want 126.2369", buy.AvgPrice.String())
	}
	if buy.Freq != 3475 {
		t.Fatalf("buy.Freq = %d, want 3475", buy.Freq)
	}

	sell := rows[1]
	if sell.Side != domain.SideSell || sell.BrokerCode != "ZP" || sell.Ticker != "BUMI" {
		t.Fatalf("unexpected sell identity: %+v", sell)
	}
	if sell.Lot != 2036391 {
		t.Fatalf("sell.Lot = %d, want positive 2036391", sell.Lot)
	}
	if sell.GrossShares != 233986500 {
		t.Fatalf("sell.GrossShares = %d, want 233986500", sell.GrossShares)
	}
	if !sell.Value.Equal(decimal.RequireFromString("25545129400.00")) {
		t.Fatalf("sell.Value = %s, want positive 25545129400.00", sell.Value.StringFixed(2))
	}
	if !sell.GrossValue.Equal(decimal.RequireFromString("29356174800.00")) {
		t.Fatalf("sell.GrossValue = %s, want 29356174800.00", sell.GrossValue.StringFixed(2))
	}
	if !sell.AvgPrice.Equal(decimal.RequireFromString("125.4610")) {
		t.Fatalf("sell.AvgPrice = %s, want 125.4610", sell.AvgPrice.String())
	}
	if sell.Freq != 1955 {
		t.Fatalf("sell.Freq = %d, want 1955", sell.Freq)
	}
}

func TestNormalizeBroksumEmptyZeroTrade(t *testing.T) {
	payload := []byte(`{"message":"ok","data":{"broker_summary":{"brokers_buy":[],"brokers_sell":[],"symbol":"BUMI"},"from":"2026-11-23"}}`)
	rows, err := NormalizeBroksum(payload, BroksumOptions{})
	if err != nil {
		t.Fatalf("expected nil error for empty arrays, got: %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("len(rows) = %d, want 0", len(rows))
	}
}

func TestNormalizeBroksumSoftThrottledPayload(t *testing.T) {
	payload := []byte(`{"message":"Successfully retrieved market detector data","data":{"bandar_detector":{"average":0},"broker_summary":{"brokers_buy":[],"brokers_sell":[],"symbol":""},"from":"","to":""}}`)
	rows, err := NormalizeBroksum(payload, BroksumOptions{FallbackTicker: "TLKM"})
	if !errors.Is(err, domain.ErrRateLimited) {
		t.Fatalf("expected ErrRateLimited for soft-throttled payload, got err=%v rows=%d", err, len(rows))
	}
}

func TestNormalizeBroksumMalformedNumber(t *testing.T) {
	payload := []byte(`{"data":{"broker_summary":{"brokers_buy":[{"netbs_broker_code":"AK","netbs_date":"20261123","netbs_stock_code":"BUMI","blot":"bad-sci","bval":"100"}],"brokers_sell":[]}}}`)
	if _, err := NormalizeBroksum(payload, BroksumOptions{}); err == nil {
		t.Fatal("expected error for malformed scientific number, got nil")
	}
}

func TestNormalizeBroksumFallbacks(t *testing.T) {
	payload := []byte(`{"data":{"from":"2026-11-20","broker_summary":{"brokers_buy":[{"netbs_broker_code":"yp","blot":"10","bval":"500000","netbs_buy_avg_price":"500","freq":""}],"brokers_sell":[]}}}`)
	rows, err := NormalizeBroksum(payload, BroksumOptions{FallbackTicker: "bbca"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(rows) != 1 || rows[0].Ticker != "BBCA" || rows[0].BrokerCode != "YP" {
		t.Fatalf("unexpected fallback result: %+v", rows)
	}
	if rows[0].TradeDate != time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC) {
		t.Fatalf("unexpected fallback TradeDate: %v", rows[0].TradeDate)
	}
}
