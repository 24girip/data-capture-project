package normalizer

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/shopspring/decimal"

	"stockbit-capture/internal/domain"
)

type DoneDetailOptions struct {
	FallbackTradeDate time.Time
	FallbackTicker    string
}

type rawDoneDetailResponse struct {
	Message string `json:"message"`
	Data    struct {
		IsOpenMarket  bool                `json:"is_open_market"`
		IsShowBS      bool                `json:"is_show_bs"`
		Date          FlexString          `json:"date"`
		RunningTrade  []rawDoneDetailItem `json:"running_trade"`
		RunningTrades []rawDoneDetailItem `json:"running_trades"`
		Trades        []rawDoneDetailItem `json:"trades"`
	} `json:"data"`
}

// FlexValue unmarshals either Stockbit's {"raw": 178640, "formatted": "178.6K"} object
// or a plain string/number value.
type FlexValue string

func (f *FlexValue) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*f = ""
		return nil
	}
	if trimmed[0] == '{' {
		var obj struct {
			Raw FlexString `json:"raw"`
		}
		if err := json.Unmarshal(trimmed, &obj); err != nil {
			return err
		}
		*f = FlexValue(obj.Raw)
		return nil
	}
	var fs FlexString
	if err := fs.UnmarshalJSON(trimmed); err != nil {
		return err
	}
	*f = FlexValue(fs)
	return nil
}

type rawDoneDetailItem struct {
	TradeNumber  FlexString `json:"trade_number"`
	ID           FlexString `json:"id"`
	Time         FlexString `json:"time"`
	TradeTime    FlexString `json:"trade_time"`
	Timestamp    FlexString `json:"timestamp"`
	Date         FlexString `json:"date"`
	TradeDate    FlexString `json:"trade_date"`
	Code         FlexString `json:"code"`
	Symbol       FlexString `json:"symbol"`
	Ticker       FlexString `json:"ticker"`
	Price        FlexString `json:"price"`
	Lot          FlexString `json:"lot"`
	Volume       FlexString `json:"volume"`
	Value        FlexValue  `json:"value"`
	ValueTotal   FlexValue  `json:"value_total"`
	Change       FlexString `json:"change"`
	ChangeText   FlexString `json:"change_text"`
	Action       FlexString `json:"action"`
	MarketBoard  FlexString `json:"market_board"`
	Board        FlexString `json:"board"`
	Buyer        FlexString `json:"buyer"`
	BuyerBroker  FlexString `json:"buyer_broker"`
	BuyerType    FlexString `json:"buyer_type"`
	Seller       FlexString `json:"seller"`
	SellerBroker FlexString `json:"seller_broker"`
	SellerType   FlexString `json:"seller_type"`
}

// NormalizeDoneDetail transforms a Stockbit Running Trade JSON payload into
// normalized DoneDetail ticks plus the pagination cursor (last item's trade_number).
func NormalizeDoneDetail(raw []byte, opts DoneDetailOptions) ([]domain.DoneDetail, string, error) {
	var resp rawDoneDetailResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, "", fmt.Errorf("unmarshal done detail json: %w", err)
	}

	items := resp.Data.RunningTrade
	if len(items) == 0 {
		items = resp.Data.RunningTrades
	}
	if len(items) == 0 {
		items = resp.Data.Trades
	}
	if len(items) == 0 {
		if strings.TrimSpace(string(resp.Data.Date)) == "" && !resp.Data.IsOpenMarket && !resp.Data.IsShowBS {
			return nil, "", fmt.Errorf("%w: stockbit returned soft-throttled or unavailable empty payload (blank date)", domain.ErrRateLimited)
		}
		return nil, "", nil
	}

	out := make([]domain.DoneDetail, 0, len(items))
	var nextCursor string

	for i, item := range items {
		ticker := strings.ToUpper(strings.TrimSpace(firstNonEmpty(
			string(item.Code),
			string(item.Symbol),
			string(item.Ticker),
			opts.FallbackTicker,
		)))
		if ticker == "" {
			return nil, "", fmt.Errorf("done detail[%d]: missing ticker", i)
		}

		tradeDate, err := parseDoneDetailDate(
			firstNonEmpty(string(item.Date), string(item.TradeDate)),
			string(resp.Data.Date),
			opts.FallbackTradeDate,
		)
		if err != nil {
			return nil, "", fmt.Errorf("ticker %s done detail[%d]: %w", ticker, i, err)
		}

		tradeTime := normalizeDoneDetailTime(firstNonEmpty(
			string(item.Time),
			string(item.TradeTime),
			string(item.Timestamp),
		))

		priceRaw := string(item.Price)
		priceDec, err := parseCommaDecimal(priceRaw, false)
		if err != nil {
			return nil, "", fmt.Errorf("ticker %s done detail[%d] price (%q): %w", ticker, i, priceRaw, err)
		}

		lotRaw := firstNonEmpty(string(item.Lot), string(item.Volume))
		lotDec, err := parseCommaDecimal(lotRaw, true)
		if err != nil {
			return nil, "", fmt.Errorf("ticker %s done detail[%d] lot (%q): %w", ticker, i, lotRaw, err)
		}
		lot := lotDec.Abs().Round(2)

		valRaw := firstNonEmpty(string(item.Value), string(item.ValueTotal))
		var valDec decimal.Decimal
		if strings.TrimSpace(valRaw) != "" {
			valDec, err = parseCommaDecimal(valRaw, false)
			if err != nil {
				return nil, "", fmt.Errorf("ticker %s done detail[%d] value (%q): %w", ticker, i, valRaw, err)
			}
			valDec = valDec.Abs().Round(2)
		} else {
			valDec = priceDec.Mul(lot).Mul(decimal.NewFromInt(100)).Round(2)
		}

		rawTN := strings.TrimSpace(firstNonEmpty(string(item.TradeNumber), string(item.ID)))
		tradeNumber := rawTN
		if tradeNumber == "" {
			tradeNumber = fmt.Sprintf("%s-%s-%s-%d", tradeTime, priceDec.Round(0).String(), lot.String(), i)
		}
		if rawTN != "" {
			nextCursor = rawTN
		}

		buyerBroker, buyerType := parseBrokerAndType(
			firstNonEmpty(string(item.Buyer), string(item.BuyerBroker)),
			string(item.BuyerType),
		)
		sellerBroker, sellerType := parseBrokerAndType(
			firstNonEmpty(string(item.Seller), string(item.SellerBroker)),
			string(item.SellerType),
		)

		out = append(out, domain.DoneDetail{
			TradeDate:    tradeDate,
			Ticker:       ticker,
			TradeNumber:  tradeNumber,
			TradeTime:    tradeTime,
			Price:        priceDec.Round(2),
			Lot:          lot,
			Value:        valDec,
			ChangeText:   strings.TrimSpace(firstNonEmpty(string(item.Change), string(item.ChangeText))),
			Action:       normalizeTradeAction(string(item.Action)),
			MarketBoard:  normalizeMarketBoard(firstNonEmpty(string(item.MarketBoard), string(item.Board))),
			BuyerBroker:  buyerBroker,
			BuyerType:    buyerType,
			SellerBroker: sellerBroker,
			SellerType:   sellerType,
		})
	}

	return out, nextCursor, nil
}

func parseCommaDecimal(raw string, allowEmpty bool) (decimal.Decimal, error) {
	cleaned := strings.ReplaceAll(strings.TrimSpace(raw), ",", "")
	return parseDecimal(cleaned, allowEmpty)
}

func parseDoneDetailDate(itemDate, respDate string, fallback time.Time) (time.Time, error) {
	for _, raw := range []string{itemDate, respDate} {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		for _, layout := range []string{"2006-01-02", "20060102", "02-01-2006", "2006/01/02"} {
			if dt, err := time.Parse(layout, s); err == nil {
				return time.Date(dt.Year(), dt.Month(), dt.Day(), 0, 0, 0, 0, time.UTC), nil
			}
		}
		return time.Time{}, fmt.Errorf("invalid date %q", s)
	}
	if !fallback.IsZero() {
		return time.Date(fallback.Year(), fallback.Month(), fallback.Day(), 0, 0, 0, 0, time.UTC), nil
	}
	loc, err := time.LoadLocation("Asia/Jakarta")
	if err != nil {
		loc = time.FixedZone("WIB", 7*3600)
	}
	nowWIB := time.Now().In(loc)
	return time.Date(nowWIB.Year(), nowWIB.Month(), nowWIB.Day(), 0, 0, 0, 0, time.UTC), nil
}

func normalizeDoneDetailTime(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "00:00:00"
	}
	// Handle ISO timestamps like 2026-11-27T14:25:10.123Z or "2026-11-27 14:25:10".
	if idx := strings.IndexAny(s, "T "); idx >= 0 {
		s = strings.TrimSpace(s[idx+1:])
	}
	s = strings.TrimSuffix(s, "Z")
	if dot := strings.IndexByte(s, '.'); dot >= 0 {
		s = s[:dot]
	}
	if plus := strings.IndexAny(s, "+-"); plus > 0 {
		s = s[:plus]
	}
	if len(s) == 5 {
		s += ":00"
	}
	if tm, err := time.Parse("15:04:05", s); err == nil {
		return tm.Format("15:04:05")
	}
	return "00:00:00"
}

func normalizeTradeAction(raw string) string {
	s := strings.ToUpper(strings.TrimSpace(raw))
	switch {
	case s == "BUY" || s == "B" || s == "HAKA" || strings.Contains(s, "BUY"):
		return domain.ActionBuy
	case s == "SELL" || s == "S" || s == "HAKI" || strings.Contains(s, "SELL"):
		return domain.ActionSell
	default:
		return domain.ActionOther
	}
}

func normalizeMarketBoard(raw string) string {
	s := strings.ToUpper(strings.TrimSpace(raw))
	switch {
	case s == "" || s == "RG" || strings.Contains(s, "REGULER"):
		return "RG"
	case s == "TN" || strings.Contains(s, "TUNAI") || strings.Contains(s, "CASH"):
		return "TN"
	case s == "NG" || strings.Contains(s, "NEGO"):
		return "NG"
	default:
		if len(s) > 16 {
			return s[:16]
		}
		return s
	}
}

func parseBrokerAndType(rawCode, rawType string) (string, string) {
	code := strings.ToUpper(strings.TrimSpace(rawCode))
	if code == "" || code == "-" || code == "--" || code == "N/A" {
		return "", ""
	}

	inferredType := ""
	if idx := strings.IndexByte(code, '['); idx >= 0 {
		tagPart := strings.TrimSpace(code[idx:])
		code = strings.TrimSpace(code[:idx])
		switch {
		case strings.Contains(tagPart, "F"):
			inferredType = "Asing"
		case strings.Contains(tagPart, "D"):
			inferredType = "Lokal"
		case strings.Contains(tagPart, "P") || strings.Contains(tagPart, "G"):
			inferredType = "Pemerintah"
		}
	}

	if code == "" || code == "-" || code == "--" {
		return "", ""
	}

	normType := normalizeBrokerTypeLabel(rawType)
	if normType == "" {
		normType = inferredType
	}
	return code, normType
}

func normalizeBrokerTypeLabel(raw string) string {
	s := strings.ToUpper(strings.TrimSpace(raw))
	switch {
	case s == "":
		return ""
	case strings.Contains(s, "FOREIGN") || strings.Contains(s, "ASING"):
		return "Asing"
	case strings.Contains(s, "DOMESTIC") || strings.Contains(s, "LOKAL") || strings.Contains(s, "LOCAL"):
		return "Lokal"
	case strings.Contains(s, "GOVERNMENT") || strings.Contains(s, "PEMERINTAH"):
		return "Pemerintah"
	default:
		return strings.TrimSpace(raw)
	}
}
