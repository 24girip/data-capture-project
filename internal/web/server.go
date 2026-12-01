package web

import (
	"bytes"
	"context"
	"embed"
	"fmt"
	"html/template"
	"net/http"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/shopspring/decimal"

	"stockbit-capture/internal/config"
	"stockbit-capture/internal/domain"
	"stockbit-capture/internal/worker"
)

//go:embed templates/*.html templates/partials/*.html
var templateFS embed.FS

type DashboardStore interface {
	GetDashboardStats(ctx context.Context) (domain.DashboardStats, error)
	GetRecentDateProgress(ctx context.Context, limit int) ([]domain.DateProgress, error)
}

type LogStore interface {
	QueryLogs(ctx context.Context, filter domain.LogFilter) ([]domain.CaptureLog, int64, error)
}

type BroksumStore interface {
	GetByTickerAndDate(ctx context.Context, ticker, tradeDate string) ([]domain.BrokerSummary, []domain.BrokerSummary, error)
	QueryBroksum(ctx context.Context, filter domain.BroksumFilter) ([]domain.BrokerSummary, []domain.BrokerSummary, error)
	GetAvailableDates(ctx context.Context, ticker string, limit int) ([]string, error)
	GetMarketOverview(ctx context.Context, topLimit int) (domain.MarketBroksumOverview, error)
	GetEmitterTrend(ctx context.Context, ticker string, random bool, excludeTicker string) (*domain.EmitterTrend, error)
}

type OrderBookStore interface {
	ListSnapshots(ctx context.Context, ticker string, limit int) ([]domain.OrderBookSnapshot, error)
	ListLatestPerTicker(ctx context.Context, limit int) ([]domain.OrderBookSnapshot, error)
	GetSnapshotWithLevels(ctx context.Context, ticker string, snapshotID int64) (*domain.OrderBookSnapshot, error)
	GetSnapshotAtOrBefore(ctx context.Context, ticker string, targetTime time.Time) (*domain.OrderBookSnapshot, error)
}

type LiveOrderBookProvider interface {
	Register(ticker string) bool
	Unregister(ticker string)
	GetCached(ticker string) (worker.LiveBookEntry, bool)
	IsMarketOpen() bool
	PinSnapshot(ctx context.Context, ticker string) (int64, error)
}

type TickerStore interface {
	List(ctx context.Context, filter domain.TickerFilter) ([]domain.Ticker, int64, error)
}

type DoneDetailStore interface {
	QueryDoneDetails(ctx context.Context, filter domain.DoneDetailFilter) ([]domain.DoneDetail, int64, error)
	GetSummary(ctx context.Context, filter domain.DoneDetailFilter) (domain.DoneDetailSummary, error)
	GetAvailableDates(ctx context.Context, ticker string, limit int) ([]string, error)
	CountByTickerAndDate(ctx context.Context, ticker, tradeDate string) (int64, error)
	GetTapeCaptureState(ctx context.Context, ticker, tradeDate string) (domain.TapeCaptureState, error)
}

type TradeBookStore interface {
	GetSummary(ctx context.Context, ticker, tradeDate string) (domain.TradeBookSummary, error)
	GetAvailableDates(ctx context.Context, ticker string, limit int) ([]string, error)
	CountByTickerAndDate(ctx context.Context, ticker, tradeDate string) (int64, error)
}

type TradeBookLazyLoader interface {
	EnsureLoaded(ctx context.Context, ticker, tradeDate string) (bool, error)
}

type Dependencies struct {
	Dashboard       DashboardStore
	Logs            LogStore
	Broksum         BroksumStore
	OrderBook       OrderBookStore
	Tickers         TickerStore
	DoneDetail       DoneDetailStore
	TradeBook        TradeBookStore
	TradeBookLoader  TradeBookLazyLoader
	LiveOrderBook    LiveOrderBookProvider
	OrderBookPollSec int
	Tokens           config.TokenProvider
	Commands        CommandExecutor
	Tape            TapeLoader
	MarketHolidays  map[string]struct{}
}

type Server struct {
	deps     Dependencies
	pages    map[string]*template.Template
	partials map[string]*template.Template
	mux      *http.ServeMux
	wibLoc   *time.Location
}

func NewServer(deps Dependencies) (*Server, error) {
	loc, err := time.LoadLocation("Asia/Jakarta")
	if err != nil {
		loc = time.FixedZone("WIB", 7*3600)
	}

	s := &Server{
		deps:     deps,
		pages:    make(map[string]*template.Template),
		partials: make(map[string]*template.Template),
		mux:      http.NewServeMux(),
		wibLoc:   loc,
	}

	if err := s.parseTemplates(); err != nil {
		return nil, err
	}
	s.registerRoutes()
	return s, nil
}

func (s *Server) Handler() http.Handler {
	return s.mux
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("GET /", s.handleDashboard)
	s.mux.HandleFunc("GET /partials/stats", s.handleStatsPartial)
	s.mux.HandleFunc("GET /partials/trend", s.handleTrendPartial)
	s.mux.HandleFunc("GET /commands", s.handleCommands)
	s.mux.HandleFunc("GET /partials/command-status", s.handleCommandStatusPartial)
	s.mux.HandleFunc("POST /commands/run", s.handleCommandRun)
	s.mux.HandleFunc("POST /commands/cancel", s.handleCommandCancel)
	s.mux.HandleFunc("GET /logs", s.handleLogs)
	s.mux.HandleFunc("GET /partials/logs", s.handleLogsPartial)
	s.mux.HandleFunc("GET /broksum", s.handleBroksum)
	s.mux.HandleFunc("GET /partials/broksum", s.handleBroksumPartial)
	s.mux.HandleFunc("GET /done-details", s.handleDoneDetail)
	s.mux.HandleFunc("GET /partials/done-details", s.handleDoneDetailPartial)
	s.mux.HandleFunc("GET /partials/done-details/tape", s.handleDoneDetailTapePartial)
	s.mux.HandleFunc("POST /done-details/tape/load", s.handleDoneDetailTapeLoad)
	s.mux.HandleFunc("GET /orderbook", s.handleOrderBook)
	s.mux.HandleFunc("GET /partials/orderbook", s.handleOrderBookPartial)
	s.mux.HandleFunc("GET /partials/orderbook/card", s.handleOrderBookCard)
	s.mux.HandleFunc("DELETE /partials/orderbook/card", s.handleOrderBookCardDelete)
	s.mux.HandleFunc("POST /partials/orderbook/pin", s.handleOrderBookPin)
	s.mux.HandleFunc("GET /tickers", s.handleTickers)
	s.mux.HandleFunc("GET /partials/tickers", s.handleTickersPartial)
	s.mux.HandleFunc("GET /token", s.handleTokenGet)
	s.mux.HandleFunc("POST /token", s.handleTokenPost)
}

func (s *Server) parseTemplates() error {
	funcs := template.FuncMap{
		"formatInt": formatAnyIntWithCommas,
		"formatIDR": formatIDR,
		"formatCompactIDR": func(d decimal.Decimal) string {
			return formatCompactIDR(d, false)
		},
		"formatSignedCompactIDR": func(d decimal.Decimal) string {
			return formatCompactIDR(d, true)
		},
		"formatCompactDec": func(d decimal.Decimal) string {
			return formatCompactMagnitude(d)
		},
		"formatCompactInt": func(n int64) string {
			return formatCompactMagnitude(decimal.NewFromInt(n))
		},
		"priceCompareClass": priceCompareClass,
		"priceDelta": func(last, prev decimal.Decimal) decimal.Decimal {
			return last.Sub(prev)
		},
		"formatSignedPrice": formatSignedPrice,
		"formatTimeShort": func(t time.Time) string {
			if t.IsZero() {
				return "—"
			}
			return t.In(s.wibLoc).Format("15:04:05 WIB")
		},
		"formatDateTimeLocal": func(t time.Time) string {
			if t.IsZero() {
				return ""
			}
			return t.In(s.wibLoc).Format("2006-01-02T15:04")
		},
		"decIsZero": func(d decimal.Decimal) bool { return d.IsZero() },
		"formatPrice": func(d decimal.Decimal) string {
			return formatDecimalSmart(d, 4)
		},
		"formatLot": func(d decimal.Decimal) string {
			return formatDecimalSmart(d, 2)
		},
		"decRatioPct": func(buy, sell decimal.Decimal) int {
			tot := buy.Add(sell)
			if !tot.IsPositive() {
				return 50
			}
			pct := buy.Mul(decimal.NewFromInt(100)).Div(tot).Round(0).IntPart()
			return int(pct)
		},
		"decLotPct": func(lot, maxLot decimal.Decimal) int {
			if !maxLot.IsPositive() || !lot.IsPositive() {
				return 0
			}
			p := int(lot.Mul(decimal.NewFromInt(100)).Div(maxLot).Round(0).IntPart())
			if p < 3 {
				return 3
			}
			if p > 100 {
				return 100
			}
			return p
		},
		"formatPct": func(f float64) string {
			return fmt.Sprintf("%+.2f%%", f)
		},
		"pctChange": func(last, prev decimal.Decimal) float64 {
			if prev.IsZero() {
				return 0
			}
			v, _ := last.Sub(prev).Div(prev).Mul(decimal.NewFromInt(100)).Float64()
			return v
		},
		"bidRatioPct": func(bid, ask int64) int {
			tot := bid + ask
			if tot <= 0 {
				return 50
			}
			return int((bid * 100) / tot)
		},
		"lotPct": func(lot, maxLot int64) int {
			if maxLot <= 0 || lot <= 0 {
				return 0
			}
			p := int((lot * 100) / maxLot)
			if p < 3 {
				return 3
			}
			if p > 100 {
				return 100
			}
			return p
		},
		"progressPct": func(done, total int64) int {
			if total <= 0 {
				return 0
			}
			p := int((done * 100) / total)
			if p > 100 {
				return 100
			}
			return p
		},
		"isNegative": func(d decimal.Decimal) bool { return d.IsNegative() },
		"isPositive": func(d decimal.Decimal) bool { return d.IsPositive() },
		"isTechNav": func(nav string) bool {
			return nav == "logs" || nav == "tickers" || nav == "token" || nav == "commands"
		},
		"sortNextDir": func(curCol, targetCol, curDir string) string {
			if strings.EqualFold(curCol, targetCol) {
				if strings.EqualFold(curDir, "asc") {
					return "desc"
				}
				return "asc"
			}
			switch strings.ToLower(targetCol) {
			case "broker_code", "broker_type", "ticker", "company_name":
				return "asc"
			default:
				return "desc"
			}
		},
		"sortArrow": func(curCol, targetCol, curDir string) string {
			if !strings.EqualFold(curCol, targetCol) {
				return ""
			}
			if strings.EqualFold(curDir, "asc") {
				return "↑"
			}
			return "↓"
		},
		"formatDate": func(t time.Time) string {
			return t.Format("2006-01-02")
		},
		"formatDatePtr": func(t *time.Time) string {
			if t == nil {
				return "—"
			}
			return t.Format("2006-01-02")
		},
		"formatTime": func(t time.Time) string {
			return t.In(s.wibLoc).Format("2006-01-02 15:04:05 WIB")
		},
		"formatTimePtr": func(t *time.Time) string {
			if t == nil {
				return "—"
			}
			return t.In(s.wibLoc).Format("2006-01-02 15:04:05 WIB")
		},
		"add": func(a, b int) int { return a + b },
		"sub": func(a, b int) int { return a - b },
	}

	pageDefs := map[string][]string{
		"dashboard": {
			"templates/layout.html",
			"templates/dashboard.html",
			"templates/partials/stats.html",
			"templates/partials/trend.html",
		},
		"commands":  {"templates/layout.html", "templates/commands.html", "templates/partials/command_runner.html"},
		"logs":      {"templates/layout.html", "templates/logs.html", "templates/partials/logs_table.html"},
		"broksum":     {"templates/layout.html", "templates/broksum.html", "templates/partials/broksum_table.html"},
		"done_detail": {"templates/layout.html", "templates/done_detail.html", "templates/partials/done_detail_view.html", "templates/partials/done_detail_tape.html"},
		"orderbook":   {"templates/layout.html", "templates/orderbook.html", "templates/partials/orderbook_card.html"},
		"tickers":   {"templates/layout.html", "templates/tickers.html", "templates/partials/tickers_table.html"},
		"token":     {"templates/layout.html", "templates/token.html"},
	}
	for name, files := range pageDefs {
		t, err := template.New(name).Funcs(funcs).ParseFS(templateFS, files...)
		if err != nil {
			return fmt.Errorf("parse page %s: %w", name, err)
		}
		s.pages[name] = t
	}

	partialDefs := map[string][]string{
		"stats_partial":            {"templates/partials/stats.html"},
		"trend_partial":            {"templates/partials/trend.html"},
		"command_status_partial":   {"templates/partials/command_runner.html"},
		"logs_table_partial":       {"templates/partials/logs_table.html"},
		"broksum_table_partial":    {"templates/partials/broksum_table.html"},
		"done_detail_view_partial": {"templates/partials/done_detail_view.html", "templates/partials/done_detail_tape.html"},
		"done_detail_tape_panel":   {"templates/partials/done_detail_tape.html"},
		"done_detail_tape_live":    {"templates/partials/done_detail_tape.html"},
		"orderbook_ladder_partial": {"templates/partials/orderbook_ladder.html"},
		"orderbook_card_partial":   {"templates/partials/orderbook_card.html"},
		"tickers_table_partial":    {"templates/partials/tickers_table.html"},
		"token_status_partial":     {"templates/token.html"},
	}
	for name, files := range partialDefs {
		t, err := template.New(name).Funcs(funcs).ParseFS(templateFS, files...)
		if err != nil {
			return fmt.Errorf("parse partial %s: %w", name, err)
		}
		s.partials[name] = t
	}
	return nil
}

func (s *Server) renderPage(w http.ResponseWriter, page string, data any) {
	t, ok := s.pages[page]
	if !ok {
		http.Error(w, "template not found", http.StatusInternalServerError)
		return
	}
	var buf bytes.Buffer
	if err := t.ExecuteTemplate(&buf, "layout.html", data); err != nil {
		http.Error(w, fmt.Sprintf("render page %s: %v", page, err), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = buf.WriteTo(w)
}

func (s *Server) renderPartial(w http.ResponseWriter, partial string, data any) {
	t, ok := s.partials[partial]
	if !ok {
		http.Error(w, "partial not found", http.StatusInternalServerError)
		return
	}
	var buf bytes.Buffer
	if err := t.ExecuteTemplate(&buf, partial, data); err != nil {
		http.Error(w, fmt.Sprintf("render partial %s: %v", partial, err), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = buf.WriteTo(w)
}

func formatAnyIntWithCommas(v any) string {
	switch n := v.(type) {
	case int64:
		return formatIntWithCommas(n)
	case int:
		return formatIntWithCommas(int64(n))
	case int32:
		return formatIntWithCommas(int64(n))
	default:
		return fmt.Sprint(v)
	}
}

func formatIntWithCommas(n int64) string {
	neg := n < 0
	if neg {
		n = -n
	}
	raw := strconv.FormatInt(n, 10)
	var b strings.Builder
	if neg {
		b.WriteByte('-')
	}
	rem := len(raw) % 3
	if rem == 0 {
		rem = 3
	}
	b.WriteString(raw[:rem])
	for i := rem; i < len(raw); i += 3 {
		b.WriteByte(',')
		b.WriteString(raw[i : i+3])
	}
	return b.String()
}

func formatIDR(d decimal.Decimal) string {
	return formatDecimalSmart(d.Round(2), 2)
}

func formatDecimalSmart(d decimal.Decimal, maxDecimals int32) string {
	rounded := d.Round(maxDecimals)
	neg := rounded.IsNegative()
	absVal := rounded.Abs()
	intPart := absVal.Truncate(0).IntPart()
	fracPart := absVal.Sub(decimal.NewFromInt(intPart))

	prefix := ""
	if neg {
		prefix = "-"
	}
	intStr := prefix + formatIntWithCommas(intPart)
	if fracPart.IsZero() {
		return intStr
	}
	fracStr := strings.TrimRight(fracPart.StringFixed(maxDecimals), "0")
	fracStr = strings.TrimPrefix(fracStr, "0")
	if fracStr == "" || fracStr == "." {
		return intStr
	}
	return intStr + fracStr
}

func formatCompactMagnitude(d decimal.Decimal) string {
	abs := d.Abs()
	trillion := decimal.NewFromInt(1_000_000_000_000)
	billion := decimal.NewFromInt(1_000_000_000)
	million := decimal.NewFromInt(1_000_000)
	thousand := decimal.NewFromInt(1_000)

	switch {
	case abs.GreaterThanOrEqual(trillion):
		return abs.Div(trillion).StringFixed(2) + "T"
	case abs.GreaterThanOrEqual(billion):
		return abs.Div(billion).StringFixed(2) + "B"
	case abs.GreaterThanOrEqual(million):
		return abs.Div(million).StringFixed(2) + "M"
	case abs.GreaterThanOrEqual(thousand):
		return abs.Div(thousand).StringFixed(1) + "K"
	default:
		return formatIntWithCommas(abs.Round(0).IntPart())
	}
}

func formatCompactIDR(d decimal.Decimal, signed bool) string {
	neg := d.IsNegative()
	abs := d.Abs()
	body := formatCompactMagnitude(d)

	prefix := "Rp "
	if neg {
		prefix = "-Rp "
	} else if signed && abs.IsPositive() {
		prefix = "+Rp "
	}
	return prefix + body
}

func formatSignedPrice(d decimal.Decimal) string {
	if d.IsZero() {
		return "0"
	}
	if d.IsNegative() {
		return formatDecimalSmart(d, 4)
	}
	return "+" + formatDecimalSmart(d, 4)
}

func priceCompareClass(price, prev decimal.Decimal) string {
	if !price.IsPositive() {
		return "text-white/45"
	}
	if !prev.IsPositive() {
		return "text-white"
	}
	switch price.Compare(prev) {
	case 1:
		return "text-accent"
	case -1:
		return "text-rose-400"
	default:
		return "text-amber-300"
	}
}
