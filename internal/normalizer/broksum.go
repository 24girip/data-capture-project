package normalizer

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/shopspring/decimal"

	"stockbit-capture/internal/domain"
)

type BroksumOptions struct {
	FallbackTradeDate time.Time
	FallbackTicker    string
	TransactionType   string
	MarketBoard       string
	InvestorType      string
}

// FlexString unmarshals JSON strings, numbers, or null into a trimmed string.
type FlexString string

func (f *FlexString) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*f = ""
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		*f = FlexString(strings.TrimSpace(s))
		return nil
	}
	*f = FlexString(string(trimmed))
	return nil
}

type rawBroksumResponse struct {
	Message string `json:"message"`
	Data    struct {
		From          FlexString `json:"from"`
		To            FlexString `json:"to"`
		BrokerSummary struct {
			Symbol      FlexString       `json:"symbol"`
			BrokersBuy  []rawBrokerEntry `json:"brokers_buy"`
			BrokersSell []rawBrokerEntry `json:"brokers_sell"`
		} `json:"broker_summary"`
	} `json:"data"`
}

type rawBrokerEntry struct {
	BrokerCode FlexString `json:"netbs_broker_code"`
	StockCode  FlexString `json:"netbs_stock_code"`
	Date       FlexString `json:"netbs_date"`
	Type       FlexString `json:"type"`
	Freq       FlexString `json:"freq"`

	BLot        FlexString `json:"blot"`
	BLotV       FlexString `json:"blotv"`
	BVal        FlexString `json:"bval"`
	BValV       FlexString `json:"bvalv"`
	BuyAvgPrice FlexString `json:"netbs_buy_avg_price"`

	SLot         FlexString `json:"slot"`
	SLotV        FlexString `json:"slotv"`
	SVal         FlexString `json:"sval"`
	SValV        FlexString `json:"svalv"`
	SellAvgPrice FlexString `json:"netbs_sell_avg_price"`
}

// NormalizeBroksum transforms a Stockbit Market Detector JSON response into domain rows.
// Empty buy/sell arrays return an empty slice and nil error (zero-trade stock).
func NormalizeBroksum(raw []byte, opts BroksumOptions) ([]domain.BrokerSummary, error) {
	var resp rawBroksumResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("unmarshal broksum json: %w", err)
	}

	buys := resp.Data.BrokerSummary.BrokersBuy
	sells := resp.Data.BrokerSummary.BrokersSell
	if len(buys) == 0 && len(sells) == 0 {
		// Stockbit returns HTTP 200 with blank metadata when historical endpoints are silently soft-throttled.
		if strings.TrimSpace(string(resp.Data.BrokerSummary.Symbol)) == "" &&
			strings.TrimSpace(string(resp.Data.From)) == "" &&
			strings.TrimSpace(string(resp.Data.To)) == "" {
			return nil, fmt.Errorf("%w: stockbit returned soft-throttled empty payload (blank symbol/from/to)", domain.ErrRateLimited)
		}
		return nil, nil
	}

	txType := firstNonEmpty(opts.TransactionType, "TRANSACTION_TYPE_NET")
	board := firstNonEmpty(opts.MarketBoard, "MARKET_BOARD_REGULER")
	investor := firstNonEmpty(opts.InvestorType, "INVESTOR_TYPE_ALL")

	out := make([]domain.BrokerSummary, 0, len(buys)+len(sells))

	for _, entry := range buys {
		row, err := normalizeBroksumEntry(entry, domain.SideBuy, string(resp.Data.BrokerSummary.Symbol), string(resp.Data.From), opts, txType, board, investor)
		if err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	for _, entry := range sells {
		row, err := normalizeBroksumEntry(entry, domain.SideSell, string(resp.Data.BrokerSummary.Symbol), string(resp.Data.From), opts, txType, board, investor)
		if err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, nil
}

func normalizeBroksumEntry(
	entry rawBrokerEntry,
	side, respSymbol, respFrom string,
	opts BroksumOptions,
	txType, board, investor string,
) (domain.BrokerSummary, error) {
	ticker := strings.ToUpper(strings.TrimSpace(firstNonEmpty(string(entry.StockCode), respSymbol, opts.FallbackTicker)))
	if ticker == "" {
		return domain.BrokerSummary{}, fmt.Errorf("missing ticker in %s entry", side)
	}

	brokerCode := strings.ToUpper(strings.TrimSpace(string(entry.BrokerCode)))
	if brokerCode == "" {
		return domain.BrokerSummary{}, fmt.Errorf("ticker %s: missing netbs_broker_code in %s entry", ticker, side)
	}

	tradeDate, err := parseBroksumDate(string(entry.Date), respFrom, opts.FallbackTradeDate)
	if err != nil {
		return domain.BrokerSummary{}, fmt.Errorf("ticker %s broker %s: %w", ticker, brokerCode, err)
	}

	var lotRaw, grossLotRaw, valRaw, grossValRaw, avgRaw string
	if side == domain.SideBuy {
		lotRaw = string(entry.BLot)
		grossLotRaw = string(entry.BLotV)
		valRaw = string(entry.BVal)
		grossValRaw = string(entry.BValV)
		avgRaw = string(entry.BuyAvgPrice)
	} else {
		lotRaw = string(entry.SLot)
		grossLotRaw = string(entry.SLotV)
		valRaw = string(entry.SVal)
		grossValRaw = string(entry.SValV)
		avgRaw = string(entry.SellAvgPrice)
	}

	lotDec, err := parseAbsDecimal(lotRaw, false)
	if err != nil {
		return domain.BrokerSummary{}, fmt.Errorf("ticker %s broker %s %s lot (%q): %w", ticker, brokerCode, side, lotRaw, err)
	}
	grossSharesDec, err := parseAbsDecimal(grossLotRaw, true)
	if err != nil {
		return domain.BrokerSummary{}, fmt.Errorf("ticker %s broker %s %s gross_shares (%q): %w", ticker, brokerCode, side, grossLotRaw, err)
	}
	valDec, err := parseAbsDecimal(valRaw, false)
	if err != nil {
		return domain.BrokerSummary{}, fmt.Errorf("ticker %s broker %s %s value (%q): %w", ticker, brokerCode, side, valRaw, err)
	}
	grossValDec, err := parseAbsDecimal(grossValRaw, true)
	if err != nil {
		return domain.BrokerSummary{}, fmt.Errorf("ticker %s broker %s %s gross_value (%q): %w", ticker, brokerCode, side, grossValRaw, err)
	}
	avgDec, err := parseDecimal(avgRaw, true)
	if err != nil {
		return domain.BrokerSummary{}, fmt.Errorf("ticker %s broker %s %s avg_price (%q): %w", ticker, brokerCode, side, avgRaw, err)
	}

	freq := 0
	if fs := strings.TrimSpace(string(entry.Freq)); fs != "" {
		freq, err = strconv.Atoi(fs)
		if err != nil {
			return domain.BrokerSummary{}, fmt.Errorf("ticker %s broker %s %s freq (%q): %w", ticker, brokerCode, side, fs, err)
		}
	}

	return domain.BrokerSummary{
		TradeDate:       tradeDate,
		Ticker:          ticker,
		BrokerCode:      brokerCode,
		Side:            side,
		BrokerType:      strings.TrimSpace(string(entry.Type)),
		Lot:             lotDec.Round(0).IntPart(),
		GrossShares:     grossSharesDec.Round(0).IntPart(),
		Value:           valDec.Round(2),
		GrossValue:      grossValDec.Round(2),
		AvgPrice:        avgDec.Round(4),
		Freq:            freq,
		TransactionType: txType,
		MarketBoard:     board,
		InvestorType:    investor,
	}, nil
}

func parseBroksumDate(netbsDate, fromDate string, fallback time.Time) (time.Time, error) {
	if s := strings.TrimSpace(netbsDate); s != "" {
		dt, err := time.Parse("20060102", s)
		if err != nil {
			return time.Time{}, fmt.Errorf("invalid netbs_date %q: %w", s, err)
		}
		return dt.UTC(), nil
	}
	if s := strings.TrimSpace(fromDate); s != "" {
		dt, err := time.Parse("2006-01-02", s)
		if err != nil {
			return time.Time{}, fmt.Errorf("invalid data.from %q: %w", s, err)
		}
		return dt.UTC(), nil
	}
	if !fallback.IsZero() {
		return time.Date(fallback.Year(), fallback.Month(), fallback.Day(), 0, 0, 0, 0, time.UTC), nil
	}
	return time.Time{}, fmt.Errorf("missing trade date")
}

func parseAbsDecimal(raw string, allowEmpty bool) (decimal.Decimal, error) {
	d, err := parseDecimal(raw, allowEmpty)
	if err != nil {
		return decimal.Zero, err
	}
	return d.Abs(), nil
}

func parseDecimal(raw string, allowEmpty bool) (decimal.Decimal, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		if allowEmpty {
			return decimal.Zero, nil
		}
		return decimal.Zero, fmt.Errorf("empty numeric value")
	}
	d, err := decimal.NewFromString(s)
	if err != nil {
		return decimal.Zero, err
	}
	return d, nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
