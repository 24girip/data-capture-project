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
	openPrice := idxStepUp(prevClose)
	highPrice := idxStepUp(base)
	lowPrice := prevClose
	araPrice := base + (base / 4)
	arbPrice := base - (base / 4)
	if arbPrice < 50 {
		arbPrice = 50
	}

	bids := make([]mockLevel, 0, m.levels)
	asks := make([]mockLevel, 0, m.levels)

	bidPrice := base
	askPrice := idxStepUp(base)
	seed := tickerSeed(code) + uint64(time.Now().Unix()%7)

	var totalBidShares, totalAskShares int64
	var totalBidFreq, totalAskFreq int64

	for i := 0; i < m.levels; i++ {
		lotBid := int64(1200 + int((seed+uint64(i)*313)%9500))
		qBid := int64(4 + int((seed+uint64(i)*29)%65))
		sharesBid := lotBid * 100
		totalBidShares += sharesBid
		totalBidFreq += qBid
		bids = append(bids, mockLevel{
			Price:    itoa64(bidPrice),
			Volume:   itoa64(sharesBid),
			QueueNum: itoa64(qBid),
		})
		bidPrice = idxStepDown(bidPrice)
		if bidPrice <= 50 {
			bidPrice = 50
		}

		lotAsk := int64(1100 + int((seed+uint64(i)*419)%9200))
		qAsk := int64(3 + int((seed+uint64(i)*37)%60))
		sharesAsk := lotAsk * 100
		totalAskShares += sharesAsk
		totalAskFreq += qAsk
		asks = append(asks, mockLevel{
			Price:    itoa64(askPrice),
			Volume:   itoa64(sharesAsk),
			QueueNum: itoa64(qAsk),
		})
		askPrice = idxStepUp(askPrice)
	}

	dayLots := (totalBidShares + totalAskShares) / 400
	if dayLots < 1000 {
		dayLots = 1000
	}
	dayShares := dayLots * 100
	dayValue := dayShares * base
	dayFreq := (totalBidFreq + totalAskFreq) * 2
	fBuy := (dayValue * 42) / 100
	fSell := (dayValue * 31) / 100

	payload := map[string]any{
		"message": "mock orderbook snapshot",
		"data": map[string]any{
			"symbol":    code,
			"lastprice": itoa64(base),
			"previous":  itoa64(prevClose),
			"open":      itoa64(openPrice),
			"high":      itoa64(highPrice),
			"low":       itoa64(lowPrice),
			"average":   itoa64(base),
			"volume":    dayShares,
			"value":     dayValue,
			"frequency": dayFreq,
			"fbuy":      fBuy,
			"fsell":     fSell,
			"ara":       map[string]any{"value": itoa64(araPrice), "visible": true},
			"arb":       map[string]any{"value": itoa64(arbPrice), "visible": true},
			"total_bid_offer": map[string]any{
				"bid": map[string]any{
					"raw_lot":  itoa64(totalBidShares),
					"raw_freq": itoa64(totalBidFreq),
				},
				"offer": map[string]any{
					"raw_lot":  itoa64(totalAskShares),
					"raw_freq": itoa64(totalAskFreq),
				},
			},
			"iepiev": map[string]any{
				"iep": map[string]any{"raw": 0, "formatted": ""},
				"iev": map[string]any{"raw": 0, "formatted": ""},
			},
			"bid":   bids,
			"offer": asks,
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
