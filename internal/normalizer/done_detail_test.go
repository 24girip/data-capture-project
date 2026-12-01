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

func TestNormalizeDoneDetailBBCAFixture(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "testdata", "done_detail_bbca_sample.json"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}

	rows, cursor, err := NormalizeDoneDetail(raw, DoneDetailOptions{})
	if err != nil {
		t.Fatalf("NormalizeDoneDetail error: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("len(rows) = %d, want 3", len(rows))
	}
	if cursor != "900012343" {
		t.Fatalf("cursor = %q, want 900012343", cursor)
	}

	wantDate := time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC)

	r0 := rows[0]
	if r0.Ticker != "BBCA" || !r0.TradeDate.Equal(wantDate) || r0.TradeTime != "15:59:52" {
		t.Fatalf("unexpected r0 identity: %+v", r0)
	}
	if !r0.Price.Equal(decimal.NewFromInt(5800)) || !r0.Lot.Equal(decimal.NewFromInt(1250)) {
		t.Fatalf("unexpected r0 price/lot: %s / %s", r0.Price, r0.Lot)
	}
	if !r0.Value.Equal(decimal.NewFromInt(725000000)) {
		t.Fatalf("r0.Value = %s, want 725000000 (5800 * 1250 * 100)", r0.Value)
	}
	if r0.Action != domain.ActionBuy || r0.MarketBoard != "RG" {
		t.Fatalf("r0 action/board = %s/%s, want BUY/RG", r0.Action, r0.MarketBoard)
	}
	if r0.BuyerBroker != "AK" || r0.BuyerType != "Asing" || r0.SellerBroker != "YP" || r0.SellerType != "Lokal" {
		t.Fatalf("r0 brokers = (%s/%s, %s/%s)", r0.BuyerBroker, r0.BuyerType, r0.SellerBroker, r0.SellerType)
	}

	r1 := rows[1]
	if r1.Action != domain.ActionSell || r1.MarketBoard != "RG" {
		t.Fatalf("r1 action/board = %s/%s, want SELL/RG", r1.Action, r1.MarketBoard)
	}
	if r1.BuyerBroker != "PD" || r1.BuyerType != "Lokal" || r1.SellerBroker != "ZP" || r1.SellerType != "Asing" {
		t.Fatalf("r1 brokers = (%s/%s, %s/%s)", r1.BuyerBroker, r1.BuyerType, r1.SellerBroker, r1.SellerType)
	}

	r2 := rows[2]
	if r2.Action != domain.ActionOther || r2.BuyerBroker != "" || r2.SellerBroker != "" {
		t.Fatalf("r2 expected OTHER and empty masked brokers, got %+v", r2)
	}
}

func TestNormalizeDoneDetailEmptyAndAliases(t *testing.T) {
	emptyPayload := []byte(`{"data":{"date":"2026-11-30","is_show_bs":true,"running_trade":[]}}`)
	rows, cursor, err := NormalizeDoneDetail(emptyPayload, DoneDetailOptions{})
	if err != nil || len(rows) != 0 || cursor != "" {
		t.Fatalf("empty payload got (%d rows, %q, %v), want (0, \"\", nil)", len(rows), cursor, err)
	}

	aliasPayload := []byte(`{"data":{"trades":[{"id":"42","timestamp":"2026-11-27T09:15:02Z","ticker":"bumi","price":130,"volume":50,"value":650000,"action":"HAKA","board":"NG","buyer":"BK","buyer_type":"FOREIGN","seller":"CC","seller_type":"PEMERINTAH"}]}}`)
	rows, cursor, err = NormalizeDoneDetail(aliasPayload, DoneDetailOptions{})
	if err != nil {
		t.Fatalf("alias payload error: %v", err)
	}
	if len(rows) != 1 || cursor != "42" {
		t.Fatalf("unexpected rows/cursor: %d / %q", len(rows), cursor)
	}
	if rows[0].Ticker != "BUMI" || rows[0].TradeTime != "09:15:02" || rows[0].MarketBoard != "NG" || rows[0].SellerType != "Pemerintah" {
		t.Fatalf("unexpected normalized alias row: %+v", rows[0])
	}
}

func TestNormalizeDoneDetailMalformedPrice(t *testing.T) {
	bad := []byte(`{"data":{"running_trade":[{"code":"BBCA","price":"bad-num","lot":"10"}]}}`)
	if _, _, err := NormalizeDoneDetail(bad, DoneDetailOptions{}); err == nil {
		t.Fatal("expected error for malformed price, got nil")
	}
}

func TestNormalizeDoneDetailRealStockbitPayload(t *testing.T) {
	payload := []byte(`{
		"message": "Successfully loaded running trade data",
		"data": {
			"is_open_market": false,
			"is_show_bs": true,
			"break_time_left_seconds": 0,
			"date": "2026-11-30",
			"running_trade": [
				{
					"id": "5165925727",
					"time": "16:22:44",
					"action": "buy",
					"code": "BMRI",
					"price": "4,060",
					"change": "+1.00%",
					"lot": "0.44",
					"is_broker_exists": true,
					"buyer": "AK [F]",
					"seller": "AK [F]",
					"trade_number": "1558073",
					"buyer_type": "BROKER_TYPE_FOREIGN",
					"seller_type": "BROKER_TYPE_FOREIGN",
					"market_board": "NG",
					"value": { "raw": 178640, "formatted": "178.6K" }
				},
				{
					"id": "5165925670",
					"time": "16:14:58",
					"action": "sell",
					"code": "BMRI",
					"price": "4,130",
					"change": "+2.74%",
					"lot": "15",
					"is_broker_exists": true,
					"buyer": "BK [F]",
					"seller": "XL [D]",
					"trade_number": "1558016",
					"buyer_type": "BROKER_TYPE_FOREIGN",
					"seller_type": "BROKER_TYPE_LOCAL",
					"market_board": "RG",
					"value": { "raw": 6195000, "formatted": "6.2M" }
				}
			]
		}
	}`)

	rows, cursor, err := NormalizeDoneDetail(payload, DoneDetailOptions{})
	if err != nil {
		t.Fatalf("NormalizeDoneDetail real payload error: %v", err)
	}
	if len(rows) != 2 || cursor != "1558016" {
		t.Fatalf("len=%d cursor=%q", len(rows), cursor)
	}

	r0 := rows[0]
	if r0.TradeNumber != "1558073" || r0.MarketBoard != "NG" || !r0.Lot.Equal(decimal.RequireFromString("0.44")) {
		t.Fatalf("unexpected r0: %+v", r0)
	}
	if !r0.Value.Equal(decimal.NewFromInt(178640)) {
		t.Fatalf("r0.Value = %s, want 178640", r0.Value)
	}
	if r0.BuyerBroker != "AK" || r0.BuyerType != "Asing" || r0.SellerType != "Asing" {
		t.Fatalf("r0 brokers = %+v", r0)
	}

	r1 := rows[1]
	if !r1.Lot.Equal(decimal.NewFromInt(15)) || !r1.Value.Equal(decimal.NewFromInt(6195000)) {
		t.Fatalf("unexpected r1 lot/value: %s / %s", r1.Lot, r1.Value)
	}
	if r1.BuyerBroker != "BK" || r1.BuyerType != "Asing" || r1.SellerBroker != "XL" || r1.SellerType != "Lokal" {
		t.Fatalf("r1 brokers = %+v", r1)
	}
}

func TestNormalizeDoneDetailSoftThrottleAndPreOpen(t *testing.T) {
	softThrottlePayload := []byte(`{"message":"Successfully loaded running trade data","data":{"is_open_market":false,"running_trade":[],"is_show_bs":false,"break_time_left_seconds":0,"date":""}}`)
	if _, _, err := NormalizeDoneDetail(softThrottlePayload, DoneDetailOptions{}); !errors.Is(err, domain.ErrRateLimited) {
		t.Fatalf("blank-date empty payload err = %v, want domain.ErrRateLimited", err)
	}

	preOpenPayload := []byte(`{"data":{"is_open_market":true,"running_trade":[],"is_show_bs":false,"date":"2026-12-01"}}`)
	rows, cursor, err := NormalizeDoneDetail(preOpenPayload, DoneDetailOptions{})
	if err != nil || len(rows) != 0 || cursor != "" {
		t.Fatalf("pre-open payload got (%d rows, %q, %v), want (0, \"\", nil)", len(rows), cursor, err)
	}

	validZeroTradePayload := []byte(`{"data":{"is_open_market":false,"running_trade":[],"is_show_bs":true,"date":"2026-11-30"}}`)
	rows, cursor, err = NormalizeDoneDetail(validZeroTradePayload, DoneDetailOptions{})
	if err != nil || len(rows) != 0 || cursor != "" {
		t.Fatalf("valid zero-trade payload got (%d rows, %q, %v), want (0, \"\", nil)", len(rows), cursor, err)
	}
}
