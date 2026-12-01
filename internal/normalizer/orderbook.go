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

var hundredDec = decimal.NewFromInt(100)

type rawOrderBookResponse struct {
	Data struct {
		Symbol        FlexString `json:"symbol"`
		LastPrice     FlexString `json:"lastprice"`
		Previous      FlexString `json:"previous"`
		Open          FlexString `json:"open"`
		High          FlexString `json:"high"`
		Low           FlexString `json:"low"`
		Average       FlexString `json:"average"`
		Volume        FlexString `json:"volume"`
		Value         FlexString `json:"value"`
		Frequency     FlexString `json:"frequency"`
		FBuy          FlexString `json:"fbuy"`
		FSell         FlexString `json:"fsell"`
		TotalBid      FlexString `json:"total_bid"`
		TotalOffer    FlexString `json:"total_offer"`
		ARA           struct {
			Value FlexString `json:"value"`
		} `json:"ara"`
		ARB struct {
			Value FlexString `json:"value"`
		} `json:"arb"`
		TotalBidOffer struct {
			Bid struct {
				RawLot  FlexString `json:"raw_lot"`
				RawFreq FlexString `json:"raw_freq"`
			} `json:"bid"`
			Offer struct {
				RawLot  FlexString `json:"raw_lot"`
				RawFreq FlexString `json:"raw_freq"`
			} `json:"offer"`
		} `json:"total_bid_offer"`
		IepIev struct {
			IEP struct {
				Raw FlexString `json:"raw"`
			} `json:"iep"`
			IEV struct {
				Raw FlexString `json:"raw"`
			} `json:"iev"`
		} `json:"iepiev"`
		Bid   []rawOrderBookLevel `json:"bid"`
		Offer []rawOrderBookLevel `json:"offer"`
	} `json:"data"`
}

type rawOrderBookLevel struct {
	Price    FlexString `json:"price"`
	Volume   FlexString `json:"volume"`
	QueueNum FlexString `json:"que_num"`
}

// NormalizeOrderBook parses a Stockbit Order Book payload into a ranked Bid/Ask ladder snapshot.
// Stockbit share-denominated quantities (bid/offer level volumes, daily volume, and total_bid_offer)
// are converted to IDX lots (shares / 100).
func NormalizeOrderBook(raw []byte, fallbackTicker string, now time.Time) (*domain.OrderBookSnapshot, error) {
	var resp rawOrderBookResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("unmarshal orderbook json: %w", err)
	}

	rawSymbol := strings.TrimSpace(string(resp.Data.Symbol))
	lastPrice, err := parseDashCommaDecimal(string(resp.Data.LastPrice))
	if err != nil {
		return nil, fmt.Errorf("orderbook lastprice (%q): %w", resp.Data.LastPrice, err)
	}

	if rawSymbol == "" && lastPrice.IsZero() && len(resp.Data.Bid) == 0 && len(resp.Data.Offer) == 0 {
		return nil, fmt.Errorf("%w: stockbit returned soft-throttled empty orderbook payload", domain.ErrRateLimited)
	}

	ticker := strings.ToUpper(strings.TrimSpace(firstNonEmpty(rawSymbol, fallbackTicker)))
	if ticker == "" {
		return nil, fmt.Errorf("missing orderbook ticker")
	}

	prevClose, err := parseDashCommaDecimal(string(resp.Data.Previous))
	if err != nil {
		return nil, fmt.Errorf("ticker %s previous (%q): %w", ticker, resp.Data.Previous, err)
	}
	openPrice, err := parseDashCommaDecimal(string(resp.Data.Open))
	if err != nil {
		return nil, fmt.Errorf("ticker %s open (%q): %w", ticker, resp.Data.Open, err)
	}
	highPrice, err := parseDashCommaDecimal(string(resp.Data.High))
	if err != nil {
		return nil, fmt.Errorf("ticker %s high (%q): %w", ticker, resp.Data.High, err)
	}
	lowPrice, err := parseDashCommaDecimal(string(resp.Data.Low))
	if err != nil {
		return nil, fmt.Errorf("ticker %s low (%q): %w", ticker, resp.Data.Low, err)
	}
	avgPrice, err := parseDashCommaDecimal(string(resp.Data.Average))
	if err != nil {
		return nil, fmt.Errorf("ticker %s average (%q): %w", ticker, resp.Data.Average, err)
	}
	araPrice, err := parseDashCommaDecimal(string(resp.Data.ARA.Value))
	if err != nil {
		return nil, fmt.Errorf("ticker %s ara (%q): %w", ticker, resp.Data.ARA.Value, err)
	}
	arbPrice, err := parseDashCommaDecimal(string(resp.Data.ARB.Value))
	if err != nil {
		return nil, fmt.Errorf("ticker %s arb (%q): %w", ticker, resp.Data.ARB.Value, err)
	}
	valueIDR, err := parseDashCommaDecimal(string(resp.Data.Value))
	if err != nil {
		return nil, fmt.Errorf("ticker %s value (%q): %w", ticker, resp.Data.Value, err)
	}
	foreignBuy, err := parseDashCommaDecimal(string(resp.Data.FBuy))
	if err != nil {
		return nil, fmt.Errorf("ticker %s fbuy (%q): %w", ticker, resp.Data.FBuy, err)
	}
	foreignSell, err := parseDashCommaDecimal(string(resp.Data.FSell))
	if err != nil {
		return nil, fmt.Errorf("ticker %s fsell (%q): %w", ticker, resp.Data.FSell, err)
	}
	volShares, err := parseDashCommaDecimal(string(resp.Data.Volume))
	if err != nil {
		return nil, fmt.Errorf("ticker %s volume (%q): %w", ticker, resp.Data.Volume, err)
	}
	volumeLot := volShares.Div(hundredDec).Round(0).IntPart()

	freqDec, err := parseDashCommaDecimal(string(resp.Data.Frequency))
	if err != nil {
		return nil, fmt.Errorf("ticker %s frequency (%q): %w", ticker, resp.Data.Frequency, err)
	}
	freq := freqDec.Round(0).IntPart()

	iepPrice, err := parseDashCommaDecimal(string(resp.Data.IepIev.IEP.Raw))
	if err != nil {
		return nil, fmt.Errorf("ticker %s iep (%q): %w", ticker, resp.Data.IepIev.IEP.Raw, err)
	}
	ievDec, err := parseDashCommaDecimal(string(resp.Data.IepIev.IEV.Raw))
	if err != nil {
		return nil, fmt.Errorf("ticker %s iev (%q): %w", ticker, resp.Data.IepIev.IEV.Raw, err)
	}
	iev := ievDec.Round(0).IntPart()

	if now.IsZero() {
		now = time.Now()
	}
	wib, err := time.LoadLocation("Asia/Jakarta")
	if err != nil {
		wib = time.FixedZone("WIB", 7*3600)
	}
	nowWIB := now.In(wib)
	tradeDate := time.Date(nowWIB.Year(), nowWIB.Month(), nowWIB.Day(), 0, 0, 0, 0, time.UTC)

	bids, sumBidLot, sumBidFreq, err := parseOrderBookSide(ticker, domain.SideBid, resp.Data.Bid, true)
	if err != nil {
		return nil, err
	}
	asks, sumAskLot, sumAskFreq, err := parseOrderBookSide(ticker, domain.SideAsk, resp.Data.Offer, false)
	if err != nil {
		return nil, err
	}

	totalBidLot, totalBidFreq := sumBidLot, sumBidFreq
	if tboBidLot := strings.TrimSpace(string(resp.Data.TotalBidOffer.Bid.RawLot)); tboBidLot != "" {
		d, err := parseDashCommaDecimal(tboBidLot)
		if err != nil {
			return nil, fmt.Errorf("ticker %s total_bid_offer.bid.raw_lot (%q): %w", ticker, tboBidLot, err)
		}
		if lots := d.Div(hundredDec).Round(0).IntPart(); lots > 0 {
			totalBidLot = lots
		}
	} else if tb := strings.TrimSpace(string(resp.Data.TotalBid)); tb != "" {
		d, err := parseDashCommaDecimal(tb)
		if err != nil {
			return nil, fmt.Errorf("ticker %s total_bid (%q): %w", ticker, tb, err)
		}
		if lots := d.Div(hundredDec).Round(0).IntPart(); lots > 0 {
			totalBidLot = lots
		}
	}
	if tboBidFreq := strings.TrimSpace(string(resp.Data.TotalBidOffer.Bid.RawFreq)); tboBidFreq != "" {
		d, err := parseDashCommaDecimal(tboBidFreq)
		if err != nil {
			return nil, fmt.Errorf("ticker %s total_bid_offer.bid.raw_freq (%q): %w", ticker, tboBidFreq, err)
		}
		if f := d.Round(0).IntPart(); f > 0 {
			totalBidFreq = f
		}
	}

	totalAskLot, totalAskFreq := sumAskLot, sumAskFreq
	if tboOfferLot := strings.TrimSpace(string(resp.Data.TotalBidOffer.Offer.RawLot)); tboOfferLot != "" {
		d, err := parseDashCommaDecimal(tboOfferLot)
		if err != nil {
			return nil, fmt.Errorf("ticker %s total_bid_offer.offer.raw_lot (%q): %w", ticker, tboOfferLot, err)
		}
		if lots := d.Div(hundredDec).Round(0).IntPart(); lots > 0 {
			totalAskLot = lots
		}
	} else if ta := strings.TrimSpace(string(resp.Data.TotalOffer)); ta != "" {
		d, err := parseDashCommaDecimal(ta)
		if err != nil {
			return nil, fmt.Errorf("ticker %s total_offer (%q): %w", ticker, ta, err)
		}
		if lots := d.Div(hundredDec).Round(0).IntPart(); lots > 0 {
			totalAskLot = lots
		}
	}
	if tboOfferFreq := strings.TrimSpace(string(resp.Data.TotalBidOffer.Offer.RawFreq)); tboOfferFreq != "" {
		d, err := parseDashCommaDecimal(tboOfferFreq)
		if err != nil {
			return nil, fmt.Errorf("ticker %s total_bid_offer.offer.raw_freq (%q): %w", ticker, tboOfferFreq, err)
		}
		if f := d.Round(0).IntPart(); f > 0 {
			totalAskFreq = f
		}
	}

	levels := make([]domain.OrderBookLevel, 0, len(bids)+len(asks))
	levels = append(levels, bids...)
	levels = append(levels, asks...)

	return &domain.OrderBookSnapshot{
		Ticker:       ticker,
		TradeDate:    tradeDate,
		CapturedAt:   now.UTC(),
		LastPrice:    lastPrice.Round(2),
		PrevClose:    prevClose.Round(2),
		OpenPrice:    openPrice.Round(2),
		HighPrice:    highPrice.Round(2),
		LowPrice:     lowPrice.Round(2),
		ARAPrice:     araPrice.Round(2),
		ARBPrice:     arbPrice.Round(2),
		AvgPrice:     avgPrice.Round(2),
		VolumeLot:    volumeLot,
		ValueIDR:     valueIDR.Round(2),
		Freq:         freq,
		ForeignBuy:   foreignBuy.Round(2),
		ForeignSell:  foreignSell.Round(2),
		TotalBidLot:  totalBidLot,
		TotalAskLot:  totalAskLot,
		TotalBidFreq: totalBidFreq,
		TotalAskFreq: totalAskFreq,
		IEP:          iepPrice.Round(2),
		IEV:          iev,
		Levels:       levels,
	}, nil
}

func parseOrderBookSide(ticker, side string, rawLevels []rawOrderBookLevel, descending bool) ([]domain.OrderBookLevel, int64, int64, error) {
	levels := make([]domain.OrderBookLevel, 0, len(rawLevels))
	var totalLot int64
	var totalFreq int64

	for i, rl := range rawLevels {
		price, err := parseDecimal(string(rl.Price), true)
		if err != nil {
			return nil, 0, 0, fmt.Errorf("ticker %s %s[%d] price (%q): %w", ticker, side, i, rl.Price, err)
		}
		if !price.GreaterThan(decimal.Zero) {
			continue
		}

		volShares, err := parseAbsDecimal(string(rl.Volume), true)
		if err != nil {
			return nil, 0, 0, fmt.Errorf("ticker %s %s[%d] volume (%q): %w", ticker, side, i, rl.Volume, err)
		}
		volLot := volShares.Div(hundredDec).Round(0).IntPart()

		queueCount := 0
		if qs := strings.ReplaceAll(strings.TrimSpace(string(rl.QueueNum)), ",", ""); qs != "" {
			queueCount, err = strconv.Atoi(qs)
			if err != nil {
				return nil, 0, 0, fmt.Errorf("ticker %s %s[%d] que_num (%q): %w", ticker, side, i, qs, err)
			}
		}

		totalLot += volLot
		totalFreq += int64(queueCount)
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
	return levels, totalLot, totalFreq, nil
}
