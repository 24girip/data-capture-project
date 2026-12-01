package stockbit

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"
)

type MockDoneDetailProvider struct {
	totalTrades int
}

func NewMockDoneDetailProvider() *MockDoneDetailProvider {
	return &MockDoneDetailProvider{totalTrades: 200}
}

type mockRunningTradeValue struct {
	Raw       int64  `json:"raw"`
	Formatted string `json:"formatted"`
}

type mockRunningTradeItem struct {
	TradeNumber string                `json:"trade_number"`
	Time        string                `json:"time"`
	Code        string                `json:"code"`
	Price       string                `json:"price"`
	Change      string                `json:"change"`
	Lot         int64                 `json:"lot"`
	Action      string                `json:"action"`
	MarketBoard string                `json:"market_board"`
	Buyer       string                `json:"buyer"`
	Seller      string                `json:"seller"`
	Value       mockRunningTradeValue `json:"value"`
}

func (m *MockDoneDetailProvider) FetchDoneDetail(_ context.Context, _ string, req DoneDetailRequest) ([]byte, error) {
	ticker := strings.ToUpper(strings.TrimSpace(req.Ticker))
	if ticker == "" {
		ticker = "BBCA"
	}

	limit := req.Limit
	if limit <= 0 {
		limit = 80
	}
	if limit > 100 {
		limit = 100
	}

	loc, err := time.LoadLocation("Asia/Jakarta")
	if err != nil {
		loc = time.FixedZone("WIB", 7*3600)
	}
	tradeDate := time.Now().In(loc)
	if req.TradeDate != nil && !req.TradeDate.IsZero() {
		tradeDate = *req.TradeDate
	}
	dateStr := tradeDate.Format("2006-01-02")

	basePrice := mockBasePrice(ticker)
	seed := tickerSeed(ticker)

	total := int64(m.totalTrades)
	if total <= 0 {
		total = 200
	}
	topSeq := int64(900000000) + int64(seed%100000)*1000 + total
	endSeq := topSeq - total + 1
	startSeq := topSeq
	if tn := strings.TrimSpace(req.TradeNumber); tn != "" {
		if parsed, err := strconv.ParseInt(tn, 10, 64); err == nil {
			startSeq = parsed - 1
		}
	}
	if startSeq > topSeq {
		startSeq = topSeq
	}

	brokers := []string{"AK [F]", "ZP [F]", "BK [F]", "YP [D]", "PD [D]", "XL [D]", "CC [P]", "NI [P]"}
	boards := []string{"RG", "RG", "RG", "RG", "RG", "RG", "TN", "NG"}

	baseTime := time.Date(tradeDate.Year(), tradeDate.Month(), tradeDate.Day(), 15, 59, 55, 0, time.UTC)

	items := make([]mockRunningTradeItem, 0, limit)
	for i := 0; i < limit; i++ {
		seq := startSeq - int64(i)
		if seq < endSeq || seq <= 0 {
			break
		}
		h := seed + uint64(seq)*2654435761
		step := int(h % 5) // 0..4 ticks around basePrice
		price := basePrice
		for s := 0; s < step-2; s++ {
			price = idxStepUp(price)
		}
		for s := 0; s < 2-step; s++ {
			price = idxStepDown(price)
		}

		action := "buy"
		if (h>>3)%5 >= 2 {
			action = "sell"
		}
		if i == limit-1 && (h>>7)%4 == 0 {
			action = ""
		}

		lot := int64(1 + (h>>5)%250)
		if (h>>11)%12 == 0 {
			lot *= 10
		}

		buyer := brokers[(h>>9)%uint64(len(brokers))]
		seller := brokers[(h>>13)%uint64(len(brokers))]
		if buyer == seller {
			seller = brokers[((h>>13)+1)%uint64(len(brokers))]
		}
		if action == "" {
			buyer = "--"
			seller = ""
		}

		chgPct := float64(price-basePrice) * 100.0 / float64(basePrice)
		offsetSec := (topSeq - seq) * 3
		tm := baseTime.Add(-time.Duration(offsetSec) * time.Second)
		if tm.Hour() < 9 {
			tm = time.Date(tradeDate.Year(), tradeDate.Month(), tradeDate.Day(), 9, 0, i%59, 0, time.UTC)
		}

		items = append(items, mockRunningTradeItem{
			TradeNumber: strconv.FormatInt(seq, 10),
			Time:        tm.Format("15:04:05"),
			Code:        ticker,
			Price:       formatWithCommas(price),
			Change:      fmt.Sprintf("%+.2f%%", chgPct),
			Lot:         lot,
			Action:      action,
			MarketBoard: boards[(h>>17)%uint64(len(boards))],
			Buyer:       buyer,
			Seller:      seller,
			Value: mockRunningTradeValue{
				Raw:       price * lot * 100,
				Formatted: formatWithCommas(price * lot * 100),
			},
		})
	}

	payload := map[string]any{
		"message": "mock running trade data",
		"data": map[string]any{
			"is_open_market": false,
			"date":           dateStr,
			"running_trade":  items,
		},
	}
	return json.Marshal(payload)
}

func formatWithCommas(n int64) string {
	s := strconv.FormatInt(n, 10)
	if len(s) <= 3 {
		return s
	}
	var b strings.Builder
	rem := len(s) % 3
	if rem == 0 {
		rem = 3
	}
	b.WriteString(s[:rem])
	for i := rem; i < len(s); i += 3 {
		b.WriteByte(',')
		b.WriteString(s[i : i+3])
	}
	return b.String()
}
