package normalizer

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/shopspring/decimal"

	"stockbit-capture/internal/domain"
)

type rawOrderBookResponse struct {
	Data struct {
		Symbol     FlexString          `json:"symbol"`
		LastPrice  FlexString          `json:"lastprice"`
		Previous   FlexString          `json:"previous"`
		TotalBid   FlexString          `json:"total_bid"`
		TotalOffer FlexString          `json:"total_offer"`
		Bid        []rawOrderBookLevel `json:"bid"`
		Offer      []rawOrderBookLevel `json:"offer"`
	} `json:"data"`
}

type rawOrderBookLevel struct {
	Price    FlexString `json:"price"`
	Volume   FlexString `json:"volume"`
	QueueNum FlexString `json:"que_num"`
}

// NormalizeOrderBook parses a Stockbit Order Book payload into a ranked Bid/Ask ladder snapshot.
func NormalizeOrderBook(raw []byte, fallbackTicker string, now time.Time) (*domain.OrderBookSnapshot, error) {
	var resp rawOrderBookResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("unmarshal orderbook json: %w", err)
	}

	ticker := strings.ToUpper(strings.TrimSpace(firstNonEmpty(string(resp.Data.Symbol), fallbackTicker)))
	if ticker == "" {
		return nil, fmt.Errorf("missing orderbook ticker")
	}

	lastPrice, err := parseDecimal(string(resp.Data.LastPrice), true)
	if err != nil {
		return nil, fmt.Errorf("ticker %s lastprice (%q): %w", ticker, resp.Data.LastPrice, err)
	}
	prevClose, err := parseDecimal(string(resp.Data.Previous), true)
	if err != nil {
		return nil, fmt.Errorf("ticker %s previous (%q): %w", ticker, resp.Data.Previous, err)
	}

	if now.IsZero() {
		now = time.Now()
	}
	wib, err := time.LoadLocation("Asia/Jakarta")
	if err != nil {
		wib = time.FixedZone("WIB", 7*3600)
	}
	nowWIB := now.In(wib)
	tradeDate := time.Date(nowWIB.Year(), nowWIB.Month(), nowWIB.Day(), 0, 0, 0, 0, time.UTC)

	bids, sumBidLot, err := parseOrderBookSide(ticker, domain.SideBid, resp.Data.Bid, true)
	if err != nil {
		return nil, err
	}
	asks, sumAskLot, err := parseOrderBookSide(ticker, domain.SideAsk, resp.Data.Offer, false)
	if err != nil {
		return nil, err
	}

	totalBidLot := sumBidLot
	if tb := strings.TrimSpace(string(resp.Data.TotalBid)); tb != "" {
		d, err := parseDecimal(tb, false)
		if err != nil {
			return nil, fmt.Errorf("ticker %s total_bid (%q): %w", ticker, tb, err)
		}
		if d.Round(0).IntPart() > 0 {
			totalBidLot = d.Round(0).IntPart()
		}
	}

	totalAskLot := sumAskLot
	if ta := strings.TrimSpace(string(resp.Data.TotalOffer)); ta != "" {
		d, err := parseDecimal(ta, false)
		if err != nil {
			return nil, fmt.Errorf("ticker %s total_offer (%q): %w", ticker, ta, err)
		}
		if d.Round(0).IntPart() > 0 {
			totalAskLot = d.Round(0).IntPart()
		}
	}

	levels := make([]domain.OrderBookLevel, 0, len(bids)+len(asks))
	levels = append(levels, bids...)
	levels = append(levels, asks...)

	return &domain.OrderBookSnapshot{
		Ticker:      ticker,
		TradeDate:   tradeDate,
		CapturedAt:  now.UTC(),
		LastPrice:   lastPrice.Round(2),
		PrevClose:   prevClose.Round(2),
		TotalBidLot: totalBidLot,
		TotalAskLot: totalAskLot,
		Levels:      levels,
	}, nil
}

func parseOrderBookSide(ticker, side string, rawLevels []rawOrderBookLevel, descending bool) ([]domain.OrderBookLevel, int64, error) {
	levels := make([]domain.OrderBookLevel, 0, len(rawLevels))
	var totalLot int64

	for i, rl := range rawLevels {
		price, err := parseDecimal(string(rl.Price), true)
		if err != nil {
			return nil, 0, fmt.Errorf("ticker %s %s[%d] price (%q): %w", ticker, side, i, rl.Price, err)
		}
		if !price.GreaterThan(decimal.Zero) {
			continue
		}

		volDec, err := parseAbsDecimal(string(rl.Volume), true)
		if err != nil {
			return nil, 0, fmt.Errorf("ticker %s %s[%d] volume (%q): %w", ticker, side, i, rl.Volume, err)
		}
		volLot := volDec.Round(0).IntPart()

		queueCount := 0
		if qs := strings.TrimSpace(string(rl.QueueNum)); qs != "" {
			queueCount, err = strconv.Atoi(qs)
			if err != nil {
				return nil, 0, fmt.Errorf("ticker %s %s[%d] que_num (%q): %w", ticker, side, i, qs, err)
			}
		}

		totalLot += volLot
		levels = append(levels, domain.OrderBookLevel{
			Side:       side,
			Price:      price.Round(2),
			VolumeLot:  volLot,
			QueueCount: queueCount,
		})
	}

	sort.Slice(levels, func(i, j int) bool {
		if descending {
			return levels[i].Price.GreaterThan(levels[j].Price)
		}
		return levels[i].Price.LessThan(levels[j].Price)
	})

	for i := range levels {
		levels[i].LevelRank = int16(i + 1)
	}
	return levels, totalLot, nil
}
