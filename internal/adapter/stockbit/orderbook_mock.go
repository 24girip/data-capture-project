package stockbit

import (
	"context"
	"encoding/json"
	"hash/fnv"
	"strings"
	"time"
)

type MockOrderBookProvider struct {
	levels int
}

func NewMockOrderBookProvider() *MockOrderBookProvider {
	return &MockOrderBookProvider{levels: 10}
}

type mockLevel struct {
	Price    string `json:"price"`
	Volume   string `json:"volume"`
	QueueNum string `json:"que_num"`
}

func (m *MockOrderBookProvider) FetchOrderBook(_ context.Context, _ string, ticker string) ([]byte, error) {
	code := strings.ToUpper(strings.TrimSpace(ticker))
	if code == "" {
		code = "BUMI"
	}

	base := mockBasePrice(code)
	prevClose := idxStepDown(base)

	bids := make([]mockLevel, 0, m.levels)
	asks := make([]mockLevel, 0, m.levels)

	bidPrice := base
	askPrice := idxStepUp(base)
	seed := tickerSeed(code) + uint64(time.Now().Unix()%7)

	for i := 0; i < m.levels; i++ {
		volBid := 1200 + int((seed+uint64(i)*313)%9500)
		qBid := 4 + int((seed+uint64(i)*29)%65)
		bids = append(bids, mockLevel{
			Price:    itoa64(bidPrice),
			Volume:   itoa(volBid),
			QueueNum: itoa(qBid),
		})
		bidPrice = idxStepDown(bidPrice)
		if bidPrice <= 50 {
			bidPrice = 50
		}

		volAsk := 1100 + int((seed+uint64(i)*419)%9200)
		qAsk := 3 + int((seed+uint64(i)*37)%60)
		asks = append(asks, mockLevel{
			Price:    itoa64(askPrice),
			Volume:   itoa(volAsk),
			QueueNum: itoa(qAsk),
		})
		askPrice = idxStepUp(askPrice)
	}

	payload := map[string]any{
		"message": "mock orderbook snapshot",
		"data": map[string]any{
			"symbol":    code,
			"lastprice": itoa64(base),
			"previous":  itoa64(prevClose),
			"bid":       bids,
			"offer":     asks,
		},
	}
	return json.Marshal(payload)
}

func mockBasePrice(ticker string) int64 {
	known := map[string]int64{
		"BUMI": 126,
		"GOTO": 72,
		"BMRI": 6450,
		"BBCA": 10150,
		"BBRI": 4350,
		"TLKM": 2750,
		"ASII": 5050,
		"ADRO": 3720,
	}
	if p, ok := known[ticker]; ok {
		return p
	}
	h := tickerSeed(ticker)
	tiers := []int64{120, 350, 1250, 3200, 6500}
	return tiers[h%uint64(len(tiers))]
}

func tickerSeed(ticker string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(ticker))
	return h.Sum64()
}

// IDXTickSize returns the official IDX price fraction for a given price tier.
func IDXTickSize(price int64) int64 {
	switch {
	case price < 200:
		return 1
	case price < 500:
		return 2
	case price < 2000:
		return 5
	case price < 5000:
		return 10
	default:
		return 25
	}
}

func idxStepUp(price int64) int64 {
	return price + IDXTickSize(price)
}

func idxStepDown(price int64) int64 {
	if price <= 1 {
		return 1
	}
	return price - IDXTickSize(price-1)
}

func itoa(v int) string {
	return itoa64(int64(v))
}

func itoa64(v int64) string {
	if v == 0 {
		return "0"
	}
	var buf [24]byte
	i := len(buf)
	neg := v < 0
	if neg {
		v = -v
	}
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
