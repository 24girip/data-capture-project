package normalizer

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/shopspring/decimal"

	"stockbit-capture/internal/domain"
)

type TradeBookOptions struct {
	FallbackTradeDate time.Time
	FallbackTicker    string
}

type rawTradeBookBucket struct {
	Lot       FlexString `json:"lot"`
	Frequency FlexString `json:"frequency"`
	ValueRaw  FlexValue  `json:"value_raw"`
}

type rawTradeBookEntry struct {
	Price     FlexString         `json:"price"`
	Buy       rawTradeBookBucket `json:"buy"`
	Sell      rawTradeBookBucket `json:"sell"`
	PreOpen   rawTradeBookBucket `json:"pre_open"`
	PostClose rawTradeBookBucket `json:"post_close"`
	Total     rawTradeBookBucket `json:"total"`
}

type rawTradeBookResponse struct {
	Message string `json:"message"`
	Data    struct {
		Book          []rawTradeBookEntry `json:"book"`
		Date          FlexString          `json:"date"`
		PreviousPrice FlexString          `json:"previous_price"`
	} `json:"data"`
}

// NormalizeTradeBook transforms a Stockbit GROUP_BY_PRICE trade-book JSON payload into domain levels.
func NormalizeTradeBook(raw []byte, opts TradeBookOptions) ([]domain.TradeBookLevel, error) {
	var resp rawTradeBookResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("unmarshal trade book json: %w", err)
	}

	if len(resp.Data.Book) == 0 {
		if strings.TrimSpace(string(resp.Data.Date)) == "" {
			return nil, fmt.Errorf("%w: stockbit returned soft-throttled empty trade book payload (blank date)", domain.ErrRateLimited)
		}
		return nil, nil
	}

	ticker := strings.ToUpper(strings.TrimSpace(opts.FallbackTicker))
	if ticker == "" {
		return nil, fmt.Errorf("trade book: missing ticker")
	}

	tradeDate, err := parseDoneDetailDate("", string(resp.Data.Date), opts.FallbackTradeDate)
	if err != nil {
		return nil, fmt.Errorf("ticker %s trade book date: %w", ticker, err)
	}

	prevClose, err := parseDashCommaDecimal(string(resp.Data.PreviousPrice))
	if err != nil {
		return nil, fmt.Errorf("ticker %s trade book previous_price (%q): %w", ticker, string(resp.Data.PreviousPrice), err)
	}

	out := make([]domain.TradeBookLevel, 0, len(resp.Data.Book))
	for i, item := range resp.Data.Book {
		priceRaw := strings.TrimSpace(string(item.Price))
		if priceRaw == "" || priceRaw == "-" || priceRaw == "--" {
			continue
		}
		price, err := parseCommaDecimal(priceRaw, false)
		if err != nil {
			return nil, fmt.Errorf("ticker %s trade book[%d] price (%q): %w", ticker, i, priceRaw, err)
		}
		price = price.Abs().Round(2)

		buyLot, buyFreq, buyVal, err := normalizeTradeBookBucket(item.Buy, "buy", ticker, i)
		if err != nil {
			return nil, err
		}
		sellLot, sellFreq, sellVal, err := normalizeTradeBookBucket(item.Sell, "sell", ticker, i)
		if err != nil {
			return nil, err
		}
		preLot, preFreq, preVal, err := normalizeTradeBookBucket(item.PreOpen, "pre_open", ticker, i)
		if err != nil {
			return nil, err
		}
		postLot, postFreq, postVal, err := normalizeTradeBookBucket(item.PostClose, "post_close", ticker, i)
		if err != nil {
			return nil, err
		}
		totLot, totFreq, totVal, err := normalizeTradeBookBucket(item.Total, "total", ticker, i)
		if err != nil {
			return nil, err
		}

		if !totLot.IsPositive() {
			totLot = buyLot.Add(sellLot).Add(preLot).Add(postLot).Round(2)
		}
		if totFreq <= 0 {
			totFreq = buyFreq + sellFreq + preFreq + postFreq
		}
		if !totVal.IsPositive() {
			totVal = buyVal.Add(sellVal).Add(preVal).Add(postVal).Round(2)
			if !totVal.IsPositive() && totLot.IsPositive() {
				totVal = price.Mul(totLot).Mul(decimal.NewFromInt(100)).Round(2)
			}
		}

		out = append(out, domain.TradeBookLevel{
			TradeDate:      tradeDate,
			Ticker:         ticker,
			Price:          price,
			PrevClose:      prevClose,
			BuyLot:         buyLot,
			BuyFreq:        buyFreq,
			BuyValue:       buyVal,
			SellLot:        sellLot,
			SellFreq:       sellFreq,
			SellValue:      sellVal,
			PreOpenLot:     preLot,
			PreOpenFreq:    preFreq,
			PreOpenValue:   preVal,
			PostCloseLot:   postLot,
			PostCloseFreq:  postFreq,
			PostCloseValue: postVal,
			TotalLot:       totLot,
			TotalFreq:      totFreq,
			TotalValue:     totVal,
		})
	}

	return out, nil
}

func normalizeTradeBookBucket(b rawTradeBookBucket, label, ticker string, idx int) (decimal.Decimal, int, decimal.Decimal, error) {
	lot, err := parseDashCommaDecimal(string(b.Lot))
	if err != nil {
		return decimal.Zero, 0, decimal.Zero, fmt.Errorf("ticker %s trade book[%d] %s.lot (%q): %w", ticker, idx, label, string(b.Lot), err)
	}
	freq, err := parseDashCommaInt(string(b.Frequency))
	if err != nil {
		return decimal.Zero, 0, decimal.Zero, fmt.Errorf("ticker %s trade book[%d] %s.frequency (%q): %w", ticker, idx, label, string(b.Frequency), err)
	}
	val, err := parseDashCommaDecimal(string(b.ValueRaw))
	if err != nil {
		return decimal.Zero, 0, decimal.Zero, fmt.Errorf("ticker %s trade book[%d] %s.value_raw (%q): %w", ticker, idx, label, string(b.ValueRaw), err)
	}
	return lot, freq, val, nil
}

func parseDashCommaDecimal(raw string) (decimal.Decimal, error) {
	s := strings.TrimSpace(raw)
	if s == "" || s == "-" || s == "--" {
		return decimal.Zero, nil
	}
	d, err := parseCommaDecimal(s, true)
	if err != nil {
		return decimal.Zero, err
	}
	return d.Abs().Round(2), nil
}

func parseDashCommaInt(raw string) (int, error) {
	s := strings.ReplaceAll(strings.TrimSpace(raw), ",", "")
	if s == "" || s == "-" || s == "--" {
		return 0, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return 0, err
	}
	if n < 0 {
		n = -n
	}
	return n, nil
}
