package web

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/shopspring/decimal"

	"stockbit-capture/internal/domain"
	"stockbit-capture/internal/planner"
)

type dashboardVM struct {
	Title          string
	Nav            string
	Stats          domain.DashboardStats
	Progress       []domain.DateProgress
	Token          domain.TokenStatus
	Overview       domain.MarketBroksumOverview
	Trend          *domain.EmitterTrend
	TrendChartJSON string
	QueryTicker    string
	OrderBookPulse []domain.OrderBookSnapshot
	Cmd            CommandSnapshot
	DefaultFrom    string
	DefaultTo      string
	DefaultDate    string
}

type trendVM struct {
	Trend          *domain.EmitterTrend
	TrendChartJSON string
	QueryTicker    string
}

type trendSeriesView struct {
	PrimaryLabel   string    `json:"primaryLabel"`
	SecondaryLabel string    `json:"secondaryLabel,omitempty"`
	Primary        []float64 `json:"primary"`
	Secondary      []float64 `json:"secondary,omitempty"`
	SecondaryAxis  string    `json:"secondaryAxis,omitempty"`
}

type trendChartPayload struct {
	Mode           string                     `json:"mode"`
	Labels         []string                   `json:"labels"`
	Primary        []float64                  `json:"primary,omitempty"`
	Secondary      []float64                  `json:"secondary,omitempty"`
	PrimaryNames   []string                   `json:"primaryNames,omitempty"`
	SecondaryNames []string                   `json:"secondaryNames,omitempty"`
	PrimaryLabel   string                     `json:"primaryLabel,omitempty"`
	SecondaryLabel string                     `json:"secondaryLabel,omitempty"`
	DefaultView    string                     `json:"defaultView,omitempty"`
	Views          map[string]trendSeriesView `json:"views,omitempty"`
}

type logsVM struct {
	Title   string
	Nav     string
	Filter  domain.LogFilter
	Logs    []domain.CaptureLog
	Total   int64
	Page    int
	HasPrev bool
	HasNext bool
}

type broksumVM struct {
	Title           string
	Nav             string
	Ticker          string
	CompanyName     string
	TradeDate       string
	Filter          domain.BroksumFilter
	Dates           []string
	HasTickerDates  bool
	Buys            []domain.BrokerSummary
	Sells           []domain.BrokerSummary
	TotalBuyValue   decimal.Decimal
	TotalSellValue  decimal.Decimal
	TotalBuyLot     int64
	TotalSellLot    int64
	ForeignNet      decimal.Decimal
	DoneDetailCount int64
	IsPartial       bool
}

type doneDetailVM struct {
	Title             string
	Nav               string
	Ticker            string
	CompanyName       string
	TradeDate         string
	Filter            domain.DoneDetailFilter
	Dates             []string
	HasTickerDates      bool
	TradeBook           domain.TradeBookSummary
	HasTradeBook        bool
	TradeBookLazyLoaded bool
	TradeBookNotice     string
	TapeState           string // DONE | QUEUED | RUNNING | ELIGIBLE | EXPIRED | FAILED
	TapeStaleIntraday bool
	TapeJob           TapeJobStatus
	TapeCapture       domain.TapeCaptureState
	TapeOpen          bool
	TapeNotice        string
	Rows              []domain.DoneDetail
	Total             int64
	Page              int
	HasPrev           bool
	HasNext           bool
	BroksumBuys       []domain.BrokerSummary
	BroksumSells      []domain.BrokerSummary
	BroksumBuyValue   decimal.Decimal
	BroksumSellValue  decimal.Decimal
	BroksumBuyLot     int64
	BroksumSellLot    int64
	IsPartial         bool
}

type LadderRow struct {
	HasBid   bool
	BidQueue int
	BidLot   int64
	BidPrice decimal.Decimal

	HasAsk   bool
	AskPrice decimal.Decimal
	AskLot   int64
	AskQueue int
}

type orderbookVM struct {
	Title     string
	Nav       string
	Ticker    string
	Snapshots []domain.OrderBookSnapshot
	Snapshot  *domain.OrderBookSnapshot
	Ladder    []LadderRow
	MaxBidLot int64
	MaxAskLot int64
	IsPartial bool
}

type orderbookPageVM struct {
	Title            string
	Nav              string
	MarketOpen       bool
	InitialMode      string
	GlobalAt         string
	PollSec          int
	DeepLinkTicker   string
	DeepLinkSnapID   int64
	DeepLinkAt       string
	DefaultCardsJSON string
}

type CardLadderRow struct {
	HasBid   bool
	BidQueue int
	BidLot   int64
	BidPrice decimal.Decimal
	BidWhale bool

	HasAsk   bool
	AskPrice decimal.Decimal
	AskLot   int64
	AskQueue int
	AskWhale bool
}

type orderbookCardVM struct {
	Ticker        string
	SlotID        string
	Mode          string
	EffectiveMode string
	RequestedAt   string
	Override      bool
	OverrideAt    string
	SnapshotID    int64
	Snapshots     []domain.OrderBookSnapshot
	Snapshot      *domain.OrderBookSnapshot
	Ladder        []CardLadderRow
	MaxSideLot    int64
	MarketOpen    bool
	PollSec       int
	PollingActive bool
	SourceLabel   string
	TradeDateStr  string
	StatusNote    string
}

type tickersVM struct {
	Title   string
	Nav     string
	Filter  domain.TickerFilter
	Tickers []domain.Ticker
	Total   int64
	Page    int
	HasPrev bool
	HasNext bool
}

type tokenVM struct {
	Title   string
	Nav     string
	Token   domain.TokenStatus
	Message string
	IsError bool
}

type commandsVM struct {
	Title       string
	Nav         string
	Cmd         CommandSnapshot
	DefaultFrom string
	DefaultTo   string
	DefaultDate string
}

func (s *Server) handleDashboard(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	vm, err := s.loadDashboardVM(r, true)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.renderPage(w, "dashboard", vm)
}

func (s *Server) handleStatsPartial(w http.ResponseWriter, r *http.Request) {
	vm, err := s.loadDashboardVM(r, false)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.renderPartial(w, "stats_partial", vm)
}

func (s *Server) loadDashboardVM(r *http.Request, includeTrend bool) (dashboardVM, error) {
	nowWIB := time.Now().In(s.wibLoc)
	vm := dashboardVM{
		Title:       "Market Analytics",
		Nav:         "dashboard",
		Token:       domain.TokenStatus{Status: domain.AuthStatusExpired},
		DefaultDate: nowWIB.Format("2006-01-02"),
		DefaultFrom: nowWIB.AddDate(0, 0, -7).Format("2006-01-02"),
		DefaultTo:   nowWIB.AddDate(0, 0, -1).Format("2006-01-02"),
	}
	if s.deps.Dashboard != nil {
		st, err := s.deps.Dashboard.GetDashboardStats(r.Context())
		if err != nil {
			return vm, err
		}
		vm.Stats = st
		prog, err := s.deps.Dashboard.GetRecentDateProgress(r.Context(), 6)
		if err != nil {
			return vm, err
		}
		vm.Progress = prog
	}
	if s.deps.Tokens != nil {
		tok, err := s.deps.Tokens.Status(r.Context())
		if err == nil && tok != nil {
			vm.Token = *tok
		}
	}
	if s.deps.Broksum != nil {
		ov, err := s.deps.Broksum.GetMarketOverview(r.Context(), 6)
		if err != nil {
			return vm, err
		}
		vm.Overview = ov
		if includeTrend {
			tr, err := s.deps.Broksum.GetEmitterTrend(r.Context(), "", true, "")
			if err != nil {
				return vm, err
			}
			vm.Trend = tr
			vm.TrendChartJSON = buildTrendChartJSON(tr)
		}
	}
	if s.deps.OrderBook != nil {
		pulse, err := s.deps.OrderBook.ListLatestPerTicker(r.Context(), 5)
		if err != nil {
			return vm, err
		}
		vm.OrderBookPulse = pulse
	}
	if s.deps.Commands != nil {
		vm.Cmd = s.deps.Commands.Snapshot()
	}
	return vm, nil
}

func (s *Server) handleTrendPartial(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	ticker := strings.ToUpper(strings.TrimSpace(q.Get("ticker")))
	randomFlag := q.Get("random") == "1" || strings.EqualFold(q.Get("random"), "true") || ticker == ""
	exclude := strings.ToUpper(strings.TrimSpace(q.Get("exclude")))

	vm := trendVM{QueryTicker: ticker}
	if s.deps.Broksum != nil {
		tr, err := s.deps.Broksum.GetEmitterTrend(r.Context(), ticker, randomFlag, exclude)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		vm.Trend = tr
		vm.TrendChartJSON = buildTrendChartJSON(tr)
	}
	s.renderPartial(w, "trend_partial", vm)
}

func buildTrendChartJSON(tr *domain.EmitterTrend) string {
	if tr == nil || len(tr.Points) == 0 {
		return ""
	}
	var payload trendChartPayload
	if len(tr.Points) >= 2 {
		payload.Mode = "trend"
		payload.DefaultView = "top5"
		top5Buy := make([]float64, 0, len(tr.Points))
		top5Sell := make([]float64, 0, len(tr.Points))
		foreignBuy := make([]float64, 0, len(tr.Points))
		foreignSell := make([]float64, 0, len(tr.Points))
		turnover := make([]float64, 0, len(tr.Points))
		vwap := make([]float64, 0, len(tr.Points))
		for _, pt := range tr.Points {
			payload.Labels = append(payload.Labels, pt.TradeDate)
			t5b, _ := pt.Top5BuyValue.Float64()
			t5s, _ := pt.Top5SellValue.Float64()
			fb, _ := pt.ForeignBuyValue.Float64()
			fs, _ := pt.ForeignSellValue.Float64()
			tv, _ := pt.BuyValue.Float64()
			vp, _ := pt.AvgPrice.Float64()
			top5Buy = append(top5Buy, t5b)
			top5Sell = append(top5Sell, t5s)
			foreignBuy = append(foreignBuy, fb)
			foreignSell = append(foreignSell, fs)
			turnover = append(turnover, tv)
			vwap = append(vwap, vp)
		}
		payload.Views = map[string]trendSeriesView{
			"top5": {
				PrimaryLabel:   "Top 5 Buyers (IDR)",
				SecondaryLabel: "Top 5 Sellers (IDR)",
				Primary:        top5Buy,
				Secondary:      top5Sell,
			},
			"foreign": {
				PrimaryLabel:   "Foreign Buy (IDR)",
				SecondaryLabel: "Foreign Sell (IDR)",
				Primary:        foreignBuy,
				Secondary:      foreignSell,
			},
			"turnover": {
				PrimaryLabel:   "Turnover (IDR)",
				SecondaryLabel: "VWAP (IDR)",
				Primary:        turnover,
				Secondary:      vwap,
				SecondaryAxis:  "y1",
			},
		}
	} else {
		payload.Mode = "brokers"
		payload.PrimaryLabel = "Top Buyers (IDR)"
		payload.SecondaryLabel = "Top Sellers (IDR)"
		n := len(tr.TopBuys)
		if len(tr.TopSells) > n {
			n = len(tr.TopSells)
		}
		if n > 5 {
			n = 5
		}
		for i := 0; i < n; i++ {
			payload.Labels = append(payload.Labels, fmt.Sprintf("#%d", i+1))
			if i < len(tr.TopBuys) {
				v, _ := tr.TopBuys[i].Value.Float64()
				payload.Primary = append(payload.Primary, v)
				payload.PrimaryNames = append(payload.PrimaryNames, tr.TopBuys[i].BrokerCode)
			} else {
				payload.Primary = append(payload.Primary, 0)
				payload.PrimaryNames = append(payload.PrimaryNames, "—")
			}
			if i < len(tr.TopSells) {
				v, _ := tr.TopSells[i].Value.Float64()
				payload.Secondary = append(payload.Secondary, v)
				payload.SecondaryNames = append(payload.SecondaryNames, tr.TopSells[i].BrokerCode)
			} else {
				payload.Secondary = append(payload.Secondary, 0)
				payload.SecondaryNames = append(payload.SecondaryNames, "—")
			}
		}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return ""
	}
	return string(raw)
}

func (s *Server) handleCommands(w http.ResponseWriter, _ *http.Request) {
	nowWIB := time.Now().In(s.wibLoc)
	vm := commandsVM{
		Title:       "Command Runner",
		Nav:         "commands",
		DefaultDate: nowWIB.Format("2006-01-02"),
		DefaultFrom: nowWIB.AddDate(0, 0, -7).Format("2006-01-02"),
		DefaultTo:   nowWIB.AddDate(0, 0, -1).Format("2006-01-02"),
	}
	if s.deps.Commands != nil {
		vm.Cmd = s.deps.Commands.Snapshot()
	}
	s.renderPage(w, "commands", vm)
}

func (s *Server) handleCommandStatusPartial(w http.ResponseWriter, _ *http.Request) {
	var snap CommandSnapshot
	if s.deps.Commands != nil {
		snap = s.deps.Commands.Snapshot()
	}
	s.renderPartial(w, "command_status_partial", snap)
}

func (s *Server) handleCommandRun(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, "invalid command form", http.StatusBadRequest)
		return
	}
	if s.deps.Commands == nil {
		snap := CommandSnapshot{
			IsError: true,
			Notice:  "Command runner is unavailable because no database pool is attached.",
		}
		s.renderPartial(w, "command_status_partial", snap)
		return
	}

	req := CommandRequest{
		Action:            strings.TrimSpace(r.FormValue("action")),
		Mode:              strings.TrimSpace(r.FormValue("mode")),
		From:              strings.TrimSpace(r.FormValue("from")),
		To:                strings.TrimSpace(r.FormValue("to")),
		Date:              strings.TrimSpace(r.FormValue("date")),
		Tickers:           strings.TrimSpace(r.FormValue("tickers")),
		AllTickers:        parseBoolParam(r.FormValue("all_tickers")),
		RecheckZero:       parseBoolParam(r.FormValue("recheck_zero")),
		IgnoreMarketHours: parseBoolParam(r.FormValue("ignore_market_hours")),
		Mock:              parseBoolParam(r.FormValue("mock")),
		SkipTradeBook:     parseBoolParam(r.FormValue("skip_trade_book")),
		TradeBookWait:     parseBoolParam(r.FormValue("trade_book_wait")),
		IntervalSec:       parseNonNegativeInt(r.FormValue("interval_sec"), 0),
		Workers:           parseNonNegativeInt(r.FormValue("workers"), 0),
	}

	err := s.deps.Commands.Start(req)
	snap := s.deps.Commands.Snapshot()
	if err != nil {
		snap.IsError = true
		snap.Notice = err.Error()
	} else {
		snap.Notice = fmt.Sprintf("Started %s in background.", req.Action)
	}

	if strings.EqualFold(r.Header.Get("HX-Request"), "true") {
		s.renderPartial(w, "command_status_partial", snap)
		return
	}
	http.Redirect(w, r, "/commands", http.StatusSeeOther)
}

func (s *Server) handleCommandCancel(w http.ResponseWriter, r *http.Request) {
	if s.deps.Commands == nil {
		s.renderPartial(w, "command_status_partial", CommandSnapshot{IsError: true, Notice: "Command runner is not configured."})
		return
	}
	err := s.deps.Commands.Cancel()
	snap := s.deps.Commands.Snapshot()
	if err != nil {
		snap.IsError = true
		snap.Notice = err.Error()
	} else {
		snap.Notice = "Cancellation signal sent to active command."
	}
	if strings.EqualFold(r.Header.Get("HX-Request"), "true") {
		s.renderPartial(w, "command_status_partial", snap)
		return
	}
	http.Redirect(w, r, "/commands", http.StatusSeeOther)
}

func (s *Server) handleLogs(w http.ResponseWriter, r *http.Request) {
	vm, err := s.loadLogsVM(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.renderPage(w, "logs", vm)
}

func (s *Server) handleLogsPartial(w http.ResponseWriter, r *http.Request) {
	vm, err := s.loadLogsVM(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.renderPartial(w, "logs_table_partial", vm)
}

func (s *Server) loadLogsVM(r *http.Request) (logsVM, error) {
	q := r.URL.Query()
	page := parsePositiveInt(q.Get("page"), 1)
	const pageSize = 50
	sortBy := strings.ToLower(strings.TrimSpace(q.Get("sort_by")))
	if sortBy == "" {
		sortBy = "trade_date"
	}
	sortDir := strings.ToLower(strings.TrimSpace(q.Get("sort_dir")))
	if sortDir != "asc" {
		sortDir = "desc"
	}
	rowFilter := strings.ToUpper(strings.TrimSpace(q.Get("row_filter")))
	if rowFilter == "" {
		rowFilter = "ALL"
	}

	filter := domain.LogFilter{
		TradeDate: strings.TrimSpace(q.Get("trade_date")),
		DataType:  strings.ToUpper(strings.TrimSpace(q.Get("data_type"))),
		Status:    strings.ToUpper(strings.TrimSpace(q.Get("status"))),
		Ticker:    strings.ToUpper(strings.TrimSpace(q.Get("ticker"))),
		RowFilter: rowFilter,
		SortBy:    sortBy,
		SortDir:   sortDir,
		Limit:     pageSize,
		Offset:    (page - 1) * pageSize,
	}

	vm := logsVM{
		Title:  "Capture Logs",
		Nav:    "logs",
		Filter: filter,
		Page:   page,
	}
	if s.deps.Logs != nil {
		rows, total, err := s.deps.Logs.QueryLogs(r.Context(), filter)
		if err != nil {
			return vm, err
		}
		vm.Logs = rows
		vm.Total = total
		vm.HasPrev = page > 1
		vm.HasNext = int64(page*pageSize) < total
	}
	return vm, nil
}

func (s *Server) handleBroksum(w http.ResponseWriter, r *http.Request) {
	vm, err := s.loadBroksumVM(r, false)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.renderPage(w, "broksum", vm)
}

func (s *Server) handleBroksumPartial(w http.ResponseWriter, r *http.Request) {
	vm, err := s.loadBroksumVM(r, true)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.renderPartial(w, "broksum_table_partial", vm)
}

func (s *Server) loadBroksumVM(r *http.Request, isPartial bool) (broksumVM, error) {
	q := r.URL.Query()
	ticker := strings.ToUpper(strings.TrimSpace(q.Get("ticker")))
	if ticker == "" {
		ticker = "BBCA"
	}
	tradeDate := strings.TrimSpace(q.Get("trade_date"))
	sortBy := strings.ToLower(strings.TrimSpace(q.Get("sort_by")))
	if sortBy == "" {
		sortBy = "value"
	}
	sortDir := strings.ToLower(strings.TrimSpace(q.Get("sort_dir")))
	if sortDir != "asc" {
		sortDir = "desc"
	}
	brokerType := strings.TrimSpace(q.Get("broker_type"))
	if brokerType == "" {
		brokerType = "ALL"
	}
	side := strings.ToUpper(strings.TrimSpace(q.Get("side")))
	if side == "" {
		side = "BOTH"
	}

	filter := domain.BroksumFilter{
		Ticker:     ticker,
		TradeDate:  tradeDate,
		BrokerType: brokerType,
		BrokerCode: strings.ToUpper(strings.TrimSpace(q.Get("broker_code"))),
		Side:       side,
		SortBy:     sortBy,
		SortDir:    sortDir,
	}

	vm := broksumVM{
		Title:     "Broker Summary",
		Nav:       "broksum",
		Ticker:    ticker,
		TradeDate: tradeDate,
		Filter:    filter,
		IsPartial: isPartial,
	}
	if s.deps.Tickers != nil {
		if tList, _, err := s.deps.Tickers.List(r.Context(), domain.TickerFilter{Search: ticker, Limit: 10}); err == nil {
			for _, t := range tList {
				if strings.EqualFold(t.Ticker, ticker) {
					vm.CompanyName = t.CompanyName
					break
				}
			}
		}
	}
	if s.deps.Broksum == nil {
		return vm, nil
	}

	dates, err := s.deps.Broksum.GetAvailableDates(r.Context(), ticker, 45)
	if err != nil {
		return vm, err
	}
	if len(dates) > 0 {
		vm.Dates = dates
		vm.HasTickerDates = true
	} else {
		allDates, err := s.deps.Broksum.GetAvailableDates(r.Context(), "", 30)
		if err != nil {
			return vm, err
		}
		vm.Dates = allDates
	}

	if vm.TradeDate == "" && len(vm.Dates) > 0 {
		vm.TradeDate = vm.Dates[0]
	}
	filter.TradeDate = vm.TradeDate
	vm.Filter = filter

	if vm.TradeDate != "" {
		buys, sells, err := s.deps.Broksum.QueryBroksum(r.Context(), filter)
		if err != nil {
			return vm, err
		}
		vm.Buys = buys
		vm.Sells = sells

		var foreignBuy, foreignSell decimal.Decimal
		for _, b := range buys {
			vm.TotalBuyValue = vm.TotalBuyValue.Add(b.Value)
			vm.TotalBuyLot += b.Lot
			if strings.EqualFold(b.BrokerType, "Asing") {
				foreignBuy = foreignBuy.Add(b.Value)
			}
		}
		for _, sl := range sells {
			vm.TotalSellValue = vm.TotalSellValue.Add(sl.Value)
			vm.TotalSellLot += sl.Lot
			if strings.EqualFold(sl.BrokerType, "Asing") {
				foreignSell = foreignSell.Add(sl.Value)
			}
		}
		vm.ForeignNet = foreignBuy.Sub(foreignSell)
		if s.deps.TradeBook != nil {
			if cnt, err := s.deps.TradeBook.CountByTickerAndDate(r.Context(), ticker, vm.TradeDate); err == nil && cnt > 0 {
				vm.DoneDetailCount = cnt
			}
		}
		if vm.DoneDetailCount == 0 && s.deps.DoneDetail != nil {
			if cnt, err := s.deps.DoneDetail.CountByTickerAndDate(r.Context(), ticker, vm.TradeDate); err == nil {
				vm.DoneDetailCount = cnt
			}
		}
	}
	return vm, nil
}

func (s *Server) handleDoneDetail(w http.ResponseWriter, r *http.Request) {
	vm, err := s.loadDoneDetailVM(r, false)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.renderPage(w, "done_detail", vm)
}

func (s *Server) handleDoneDetailPartial(w http.ResponseWriter, r *http.Request) {
	vm, err := s.loadDoneDetailVM(r, true)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.renderPartial(w, "done_detail_view_partial", vm)
}

func (s *Server) handleDoneDetailTapePartial(w http.ResponseWriter, r *http.Request) {
	filter, page := parseDoneDetailFilter(r)
	vm := doneDetailVM{
		Ticker:    filter.Ticker,
		TradeDate: filter.TradeDate,
		Filter:    filter,
		Page:      page,
		TapeOpen:  true,
		IsPartial: true,
	}
	if err := s.resolveTapeSection(r.Context(), &vm); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.renderPartial(w, "done_detail_tape_live", vm)
}

func (s *Server) handleDoneDetailTapeLoad(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, "invalid tape load request", http.StatusBadRequest)
		return
	}
	ticker := strings.ToUpper(strings.TrimSpace(r.FormValue("ticker")))
	if ticker == "" {
		ticker = "BBCA"
	}
	tradeDate := strings.TrimSpace(r.FormValue("trade_date"))

	vm := doneDetailVM{
		Ticker:    ticker,
		TradeDate: tradeDate,
		Filter: domain.DoneDetailFilter{
			Ticker:    ticker,
			TradeDate: tradeDate,
			SortBy:    "trade_time",
			SortDir:   "desc",
			Limit:     50,
		},
		Page:      1,
		TapeOpen:  true,
		IsPartial: true,
	}

	dt, err := time.Parse("2006-01-02", tradeDate)
	if err != nil {
		vm.TapeNotice = fmt.Sprintf("Invalid trade date %q.", tradeDate)
		_ = s.resolveTapeSection(r.Context(), &vm)
		s.renderPartial(w, "done_detail_tape_panel", vm)
		return
	}
	if !planner.IsTapeDateEligible(dt, time.Now().In(s.wibLoc), s.deps.MarketHolidays) {
		vm.TapeNotice = "Stockbit Running Trade retention covers today and T-1 trading day only."
		_ = s.resolveTapeSection(r.Context(), &vm)
		s.renderPartial(w, "done_detail_tape_panel", vm)
		return
	}
	if s.deps.Tape == nil {
		vm.TapeNotice = "On-demand tape queue is unavailable (no database pool attached)."
		_ = s.resolveTapeSection(r.Context(), &vm)
		s.renderPartial(w, "done_detail_tape_panel", vm)
		return
	}

	job, err := s.deps.Tape.Enqueue(tradeDate, ticker)
	if err != nil {
		vm.TapeNotice = err.Error()
	} else {
		vm.TapeJob = job
	}
	if err := s.resolveTapeSection(r.Context(), &vm); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.renderPartial(w, "done_detail_tape_panel", vm)
}

func parseDoneDetailFilter(r *http.Request) (domain.DoneDetailFilter, int) {
	q := r.URL.Query()
	ticker := strings.ToUpper(strings.TrimSpace(q.Get("ticker")))
	if ticker == "" {
		ticker = "BBCA"
	}
	tradeDate := strings.TrimSpace(q.Get("trade_date"))
	brokerCode := strings.ToUpper(strings.TrimSpace(q.Get("broker")))
	if brokerCode == "" {
		brokerCode = strings.ToUpper(strings.TrimSpace(q.Get("broker_code")))
	}
	brokerSide := strings.ToUpper(strings.TrimSpace(q.Get("broker_side")))
	if brokerSide != domain.SideBuy && brokerSide != domain.SideSell {
		brokerSide = "ANY"
	}
	action := strings.ToUpper(strings.TrimSpace(q.Get("action")))
	if action == "" {
		action = "ALL"
	}
	board := strings.ToUpper(strings.TrimSpace(q.Get("market_board")))
	if board == "" {
		board = "ALL"
	}
	minLot := int64(parseNonNegativeInt(q.Get("min_lot"), 0))
	sortBy := strings.ToLower(strings.TrimSpace(q.Get("sort_by")))
	if sortBy == "" {
		sortBy = "trade_time"
	}
	sortDir := strings.ToLower(strings.TrimSpace(q.Get("sort_dir")))
	if sortDir != "asc" {
		sortDir = "desc"
	}
	page := parsePositiveInt(q.Get("page"), 1)
	const pageSize = 50

	return domain.DoneDetailFilter{
		Ticker:      ticker,
		TradeDate:   tradeDate,
		BrokerCode:  brokerCode,
		BrokerSide:  brokerSide,
		Action:      action,
		MarketBoard: board,
		MinLot:      minLot,
		SortBy:      sortBy,
		SortDir:     sortDir,
		Limit:       pageSize,
		Offset:      (page - 1) * pageSize,
	}, page
}

func (s *Server) loadDoneDetailVM(r *http.Request, isPartial bool) (doneDetailVM, error) {
	filter, page := parseDoneDetailFilter(r)
	ticker := filter.Ticker

	vm := doneDetailVM{
		Title:     "Done Details",
		Nav:       "done_detail",
		Ticker:    ticker,
		TradeDate: filter.TradeDate,
		Filter:    filter,
		Page:      page,
		IsPartial: isPartial,
	}
	if s.deps.Tickers != nil {
		if tList, _, err := s.deps.Tickers.List(r.Context(), domain.TickerFilter{Search: ticker, Limit: 10}); err == nil {
			for _, t := range tList {
				if strings.EqualFold(t.Ticker, ticker) {
					vm.CompanyName = t.CompanyName
					break
				}
			}
		}
	}

	// Collect ticker-specific dates from TradeBook, DoneDetail, and Broksum, falling back to market dates.
	dateSet := make(map[string]struct{})
	addDates := func(list []string) {
		for _, d := range list {
			if strings.TrimSpace(d) != "" {
				dateSet[d] = struct{}{}
			}
		}
	}
	if s.deps.TradeBook != nil {
		if d, err := s.deps.TradeBook.GetAvailableDates(r.Context(), ticker, 45); err != nil {
			return vm, err
		} else {
			addDates(d)
		}
	}
	if s.deps.DoneDetail != nil {
		if d, err := s.deps.DoneDetail.GetAvailableDates(r.Context(), ticker, 45); err != nil {
			return vm, err
		} else {
			addDates(d)
		}
	}
	if s.deps.Broksum != nil {
		if d, err := s.deps.Broksum.GetAvailableDates(r.Context(), ticker, 45); err != nil {
			return vm, err
		} else {
			addDates(d)
		}
	}
	if len(dateSet) > 0 {
		vm.HasTickerDates = true
	} else {
		if s.deps.TradeBook != nil {
			if d, err := s.deps.TradeBook.GetAvailableDates(r.Context(), "", 30); err != nil {
				return vm, err
			} else {
				addDates(d)
			}
		}
		if s.deps.DoneDetail != nil {
			if d, err := s.deps.DoneDetail.GetAvailableDates(r.Context(), "", 30); err != nil {
				return vm, err
			} else {
				addDates(d)
			}
		}
		if s.deps.Broksum != nil {
			if d, err := s.deps.Broksum.GetAvailableDates(r.Context(), "", 30); err != nil {
				return vm, err
			} else {
				addDates(d)
			}
		}
	}
	if len(dateSet) > 0 {
		dates := make([]string, 0, len(dateSet))
		for d := range dateSet {
			dates = append(dates, d)
		}
		sort.Sort(sort.Reverse(sort.StringSlice(dates)))
		if len(dates) > 45 {
			dates = dates[:45]
		}
		vm.Dates = dates
	}

	if vm.TradeDate == "" && len(vm.Dates) > 0 {
		vm.TradeDate = vm.Dates[0]
	}
	filter.TradeDate = vm.TradeDate
	vm.Filter = filter

	if s.deps.TradeBook != nil && vm.TradeDate != "" {
		tb, err := s.deps.TradeBook.GetSummary(r.Context(), ticker, vm.TradeDate)
		if err != nil {
			return vm, err
		}
		if len(tb.Levels) == 0 && s.deps.TradeBookLoader != nil {
			loaded, loadErr := s.deps.TradeBookLoader.EnsureLoaded(r.Context(), ticker, vm.TradeDate)
			if loadErr != nil {
				vm.TradeBookNotice = fmt.Sprintf("On-demand Trade Book load skipped: %v", loadErr)
			} else if loaded {
				vm.TradeBookLazyLoaded = true
				if refreshedTB, refErr := s.deps.TradeBook.GetSummary(r.Context(), ticker, vm.TradeDate); refErr != nil {
					vm.TradeBookNotice = fmt.Sprintf("Trade Book reload error: %v", refErr)
				} else {
					tb = refreshedTB
				}
			}
		}
		vm.TradeBook = tb
		vm.HasTradeBook = len(tb.Levels) > 0
	}

	if err := s.resolveTapeSection(r.Context(), &vm); err != nil {
		return vm, err
	}
	vm.TapeOpen = filter.BrokerCode != "" || vm.TapeState == "QUEUED" || vm.TapeState == "RUNNING" || parseBoolParam(r.URL.Query().Get("tape_open"))

	if s.deps.Broksum != nil && vm.TradeDate != "" {
		bsSide := "BOTH"
		if filter.BrokerSide == domain.SideBuy || filter.BrokerSide == domain.SideSell {
			bsSide = filter.BrokerSide
		}
		buys, sells, err := s.deps.Broksum.QueryBroksum(r.Context(), domain.BroksumFilter{
			Ticker:     ticker,
			TradeDate:  vm.TradeDate,
			BrokerCode: filter.BrokerCode,
			Side:       bsSide,
			SortBy:     "value",
			SortDir:    "desc",
		})
		if err != nil {
			return vm, err
		}
		vm.BroksumBuys = buys
		vm.BroksumSells = sells
		for _, b := range buys {
			vm.BroksumBuyValue = vm.BroksumBuyValue.Add(b.Value)
			vm.BroksumBuyLot += b.Lot
		}
		for _, sl := range sells {
			vm.BroksumSellValue = vm.BroksumSellValue.Add(sl.Value)
			vm.BroksumSellLot += sl.Lot
		}
	}

	return vm, nil
}

func (s *Server) resolveTapeSection(ctx context.Context, vm *doneDetailVM) error {
	if vm.TradeDate == "" {
		vm.TapeState = "EXPIRED"
		return nil
	}
	if s.deps.DoneDetail != nil {
		capState, err := s.deps.DoneDetail.GetTapeCaptureState(ctx, vm.Ticker, vm.TradeDate)
		if err != nil {
			return err
		}
		vm.TapeCapture = capState
	}
	if s.deps.Tape != nil {
		vm.TapeJob = s.deps.Tape.Status(vm.TradeDate, vm.Ticker)
	}

	nowWIB := time.Now().In(s.wibLoc)
	todayWIBStr := nowWIB.Format("2006-01-02")
	parsedDate, dateErr := time.Parse("2006-01-02", vm.TradeDate)
	eligible := dateErr == nil && planner.IsTapeDateEligible(parsedDate, nowWIB, s.deps.MarketHolidays)

	switch {
	case vm.TapeJob.Status == "QUEUED":
		vm.TapeState = "QUEUED"
	case vm.TapeJob.Status == "RUNNING":
		vm.TapeState = "RUNNING"
	case vm.TapeCapture.LogStatus == domain.StatusDone:
		vm.TapeState = "DONE"
		if vm.TradeDate == todayWIBStr && vm.TapeCapture.CapturedAt != nil {
			capWIB := vm.TapeCapture.CapturedAt.In(s.wibLoc)
			closeCutoff := time.Date(nowWIB.Year(), nowWIB.Month(), nowWIB.Day(), 16, 15, 0, 0, s.wibLoc)
			if capWIB.Before(closeCutoff) {
				vm.TapeStaleIntraday = true
			}
		}
	case vm.TapeJob.Status == "FAILED" || vm.TapeCapture.LogStatus == domain.StatusFailed:
		if eligible {
			vm.TapeState = "FAILED"
		} else {
			vm.TapeState = "EXPIRED"
		}
	case eligible:
		vm.TapeState = "ELIGIBLE"
	default:
		vm.TapeState = "EXPIRED"
	}

	if s.deps.DoneDetail != nil && (vm.TapeState == "DONE" || vm.TapeCapture.RowCount > 0) {
		rows, total, err := s.deps.DoneDetail.QueryDoneDetails(ctx, vm.Filter)
		if err != nil {
			return err
		}
		vm.Rows = rows
		vm.Total = total
		limit := vm.Filter.Limit
		if limit <= 0 {
			limit = 50
		}
		vm.HasPrev = vm.Page > 1
		vm.HasNext = int64(vm.Page*limit) < total
	}
	return nil
}

func (s *Server) isOrderBookMarketOpen() bool {
	if s.deps.LiveOrderBook != nil {
		return s.deps.LiveOrderBook.IsMarketOpen()
	}
	return planner.IsIDXMarketOpen(time.Now(), s.deps.MarketHolidays)
}

func (s *Server) orderBookPollSec() int {
	if s.deps.OrderBookPollSec > 0 {
		return s.deps.OrderBookPollSec
	}
	return 5
}

func (s *Server) handleOrderBook(w http.ResponseWriter, r *http.Request) {
	deepTicker := strings.ToUpper(strings.TrimSpace(r.URL.Query().Get("ticker")))
	var deepSnapID int64
	if idStr := strings.TrimSpace(r.URL.Query().Get("snapshot_id")); idStr != "" {
		deepSnapID, _ = strconv.ParseInt(idStr, 10, 64)
	}

	marketOpen := s.isOrderBookMarketOpen()
	initialMode := "snapshot"
	if marketOpen && deepSnapID == 0 {
		initialMode = "live"
	}

	globalAt := time.Now().In(s.wibLoc).Format("2006-01-02T15:04")
	deepAt := ""
	var defaults []string

	if s.deps.OrderBook != nil {
		if deepSnapID > 0 {
			snap, err := s.deps.OrderBook.GetSnapshotWithLevels(r.Context(), deepTicker, deepSnapID)
			if err == nil && snap != nil {
				if deepTicker == "" {
					deepTicker = snap.Ticker
				}
				deepAt = snap.CapturedAt.In(s.wibLoc).Format("2006-01-02T15:04")
				globalAt = deepAt
			}
		}
		latestList, err := s.deps.OrderBook.ListLatestPerTicker(r.Context(), 6)
		if err == nil && len(latestList) > 0 {
			if !marketOpen && deepAt == "" {
				globalAt = latestList[0].CapturedAt.In(s.wibLoc).Format("2006-01-02T15:04")
			}
			for _, item := range latestList {
				if item.Ticker == "" {
					continue
				}
				defaults = append(defaults, item.Ticker)
				if len(defaults) >= 3 {
					break
				}
			}
		}
	}

	if len(defaults) == 0 {
		defaults = []string{"BBCA", "BBRI", "BMRI"}
	}
	if deepTicker != "" {
		found := false
		for _, t := range defaults {
			if t == deepTicker {
				found = true
				break
			}
		}
		if !found {
			defaults = append([]string{deepTicker}, defaults...)
			if len(defaults) > 6 {
				defaults = defaults[:6]
			}
		}
	}
	defaultsJSON, _ := json.Marshal(defaults)

	vm := orderbookPageVM{
		Title:            "Order Book",
		Nav:              "orderbook",
		MarketOpen:       marketOpen,
		InitialMode:      initialMode,
		GlobalAt:         globalAt,
		PollSec:          s.orderBookPollSec(),
		DeepLinkTicker:   deepTicker,
		DeepLinkSnapID:   deepSnapID,
		DeepLinkAt:       deepAt,
		DefaultCardsJSON: string(defaultsJSON),
	}
	s.renderPage(w, "orderbook", vm)
}

func (s *Server) handleOrderBookPartial(w http.ResponseWriter, r *http.Request) {
	vm, err := s.loadOrderBookVM(r, true)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.renderPartial(w, "orderbook_ladder_partial", vm)
}

func (s *Server) handleOrderBookCard(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	ticker := strings.ToUpper(strings.TrimSpace(q.Get("ticker")))
	slotID := strings.TrimSpace(q.Get("slot"))
	if slotID == "" {
		slotID = ticker
	}
	reqMode := strings.ToLower(strings.TrimSpace(q.Get("mode")))
	if reqMode != "live" {
		reqMode = "snapshot"
	}
	override := parseBoolParam(q.Get("override"))
	atRaw := strings.TrimSpace(q.Get("at"))
	var snapID int64
	if idStr := strings.TrimSpace(q.Get("snapshot_id")); idStr != "" {
		snapID, _ = strconv.ParseInt(idStr, 10, 64)
	}

	marketOpen := s.isOrderBookMarketOpen()
	pollSec := s.orderBookPollSec()
	effectiveMode := "snapshot"
	if reqMode == "live" && marketOpen && !override && s.deps.LiveOrderBook != nil && ticker != "" {
		effectiveMode = "live"
	}

	vm := orderbookCardVM{
		Ticker:        ticker,
		SlotID:        slotID,
		Mode:          reqMode,
		EffectiveMode: effectiveMode,
		RequestedAt:   atRaw,
		Override:      override,
		OverrideAt:    atRaw,
		SnapshotID:    snapID,
		MarketOpen:    marketOpen,
		PollSec:       pollSec,
	}

	if ticker == "" {
		vm.StatusNote = "Enter a valid IDX ticker."
		s.renderPartial(w, "orderbook_card_partial", vm)
		return
	}

	if s.deps.OrderBook != nil {
		if snaps, err := s.deps.OrderBook.ListSnapshots(r.Context(), ticker, 25); err == nil {
			vm.Snapshots = snaps
		}
	}

	if effectiveMode == "live" {
		s.deps.LiveOrderBook.Register(ticker)
		vm.PollingActive = true
		entry, ok := s.deps.LiveOrderBook.GetCached(ticker)
		if ok && entry.Snapshot != nil {
			vm.Snapshot = entry.Snapshot
			vm.SourceLabel = "LIVE · " + entry.LastFetchedAt.In(s.wibLoc).Format("15:04:05")
			if entry.LastError != "" {
				vm.StatusNote = entry.LastError
			}
		} else {
			if entry.LastError != "" {
				vm.StatusNote = entry.LastError
			} else {
				vm.StatusNote = "Waiting for first live poll..."
			}
			if s.deps.OrderBook != nil {
				if fallbackSnap, err := s.deps.OrderBook.GetSnapshotWithLevels(r.Context(), ticker, 0); err == nil {
					vm.Snapshot = fallbackSnap
					vm.SourceLabel = "CACHED DB · POLLING"
				}
			}
			if vm.SourceLabel == "" {
				vm.SourceLabel = "LIVE · SYNCING"
			}
		}
	} else {
		if reqMode == "live" && !marketOpen {
			vm.StatusNote = "Market closed — live polling paused"
		}
		if s.deps.OrderBook != nil {
			var (
				snap *domain.OrderBookSnapshot
				err  error
			)
			switch {
			case snapID > 0:
				snap, err = s.deps.OrderBook.GetSnapshotWithLevels(r.Context(), ticker, snapID)
				vm.SourceLabel = fmt.Sprintf("SNAP #%d", snapID)
			case atRaw != "":
				if targetAt, parsed := parseOrderBookAtParam(atRaw, s.wibLoc); parsed {
					snap, err = s.deps.OrderBook.GetSnapshotAtOrBefore(r.Context(), ticker, targetAt)
					vm.SourceLabel = "SNAPSHOT"
				} else {
					snap, err = s.deps.OrderBook.GetSnapshotWithLevels(r.Context(), ticker, 0)
					vm.SourceLabel = "LATEST DB"
					vm.StatusNote = "Invalid timestamp; showing latest DB snapshot."
				}
			default:
				snap, err = s.deps.OrderBook.GetSnapshotWithLevels(r.Context(), ticker, 0)
				vm.SourceLabel = "LATEST DB"
			}
			if err != nil {
				if errors.Is(err, domain.ErrNotFound) {
					if vm.StatusNote == "" {
						if atRaw != "" {
							vm.StatusNote = "No archived snapshot <= selected time."
						} else {
							vm.StatusNote = "No archived snapshots yet."
						}
					}
				} else {
					vm.StatusNote = err.Error()
				}
			} else {
				vm.Snapshot = snap
			}
		}
	}

	if vm.Snapshot != nil {
		vm.Ladder, vm.MaxSideLot = buildCardLadderRows(vm.Snapshot.Levels, 10)
		vm.TradeDateStr = vm.Snapshot.TradeDate.Format("2006-01-02")
		if vm.Snapshot.ID > 0 {
			vm.SnapshotID = vm.Snapshot.ID
		}
		if vm.OverrideAt == "" {
			vm.OverrideAt = vm.Snapshot.CapturedAt.In(s.wibLoc).Format("2006-01-02T15:04")
		}
	}
	if vm.SourceLabel == "" {
		vm.SourceLabel = strings.ToUpper(effectiveMode)
	}

	s.renderPartial(w, "orderbook_card_partial", vm)
}

func (s *Server) handleOrderBookCardDelete(w http.ResponseWriter, r *http.Request) {
	ticker := strings.ToUpper(strings.TrimSpace(r.URL.Query().Get("ticker")))
	if ticker != "" && s.deps.LiveOrderBook != nil {
		s.deps.LiveOrderBook.Unregister(ticker)
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleOrderBookPin(w http.ResponseWriter, r *http.Request) {
	ticker := strings.ToUpper(strings.TrimSpace(r.URL.Query().Get("ticker")))
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if s.deps.LiveOrderBook == nil {
		_, _ = fmt.Fprint(w, `<span class="text-[10px] font-mono text-amber-300">Unavailable</span>`)
		return
	}
	snapID, err := s.deps.LiveOrderBook.PinSnapshot(r.Context(), ticker)
	if err != nil {
		_, _ = fmt.Fprintf(w, `<span class="text-[10px] font-mono text-amber-300" title="%s">Blocked</span>`, html.EscapeString(err.Error()))
		return
	}
	_, _ = fmt.Fprintf(w, `<span class="text-[10px] font-mono text-accent">Pinned #%d</span>`, snapID)
}

func parseOrderBookAtParam(raw string, loc *time.Location) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t, true
	}
	if t, err := time.ParseInLocation("2006-01-02T15:04:05", s, loc); err == nil {
		return t, true
	}
	if t, err := time.ParseInLocation("2006-01-02T15:04", s, loc); err == nil {
		return t.Add(59*time.Second + 999999999*time.Nanosecond), true
	}
	if t, err := time.ParseInLocation("2006-01-02 15:04:05", s, loc); err == nil {
		return t, true
	}
	if t, err := time.ParseInLocation("2006-01-02 15:04", s, loc); err == nil {
		return t.Add(59*time.Second + 999999999*time.Nanosecond), true
	}
	return time.Time{}, false
}

// isWhaleWall flags high-concentration orders meeting BOTH criteria:
// volume_lot / queue_count >= 200 lots/order AND average IDR value per order >= Rp 100,000,000.
func isWhaleWall(price decimal.Decimal, lot int64, freq int) bool {
	if freq <= 0 || lot <= 0 || !price.IsPositive() {
		return false
	}
	freq64 := int64(freq)
	if lot < 200*freq64 {
		return false
	}
	totalIDR := price.Mul(decimal.NewFromInt(lot)).Mul(decimal.NewFromInt(100))
	threshold := decimal.NewFromInt(100_000_000).Mul(decimal.NewFromInt(freq64))
	return totalIDR.GreaterThanOrEqual(threshold)
}

func buildCardLadderRows(levels []domain.OrderBookLevel, maxRows int) ([]CardLadderRow, int64) {
	if maxRows <= 0 {
		maxRows = 10
	}
	var bids, asks []domain.OrderBookLevel
	var maxSide int64

	for _, lv := range levels {
		switch lv.Side {
		case domain.SideBid:
			if len(bids) < maxRows {
				bids = append(bids, lv)
				if lv.VolumeLot > maxSide {
					maxSide = lv.VolumeLot
				}
			}
		case domain.SideAsk:
			if len(asks) < maxRows {
				asks = append(asks, lv)
				if lv.VolumeLot > maxSide {
					maxSide = lv.VolumeLot
				}
			}
		}
	}

	n := len(bids)
	if len(asks) > n {
		n = len(asks)
	}
	rows := make([]CardLadderRow, n)
	for i := 0; i < n; i++ {
		if i < len(bids) {
			b := bids[i]
			rows[i].HasBid = true
			rows[i].BidQueue = b.QueueCount
			rows[i].BidLot = b.VolumeLot
			rows[i].BidPrice = b.Price
			rows[i].BidWhale = isWhaleWall(b.Price, b.VolumeLot, b.QueueCount)
		}
		if i < len(asks) {
			a := asks[i]
			rows[i].HasAsk = true
			rows[i].AskPrice = a.Price
			rows[i].AskLot = a.VolumeLot
			rows[i].AskQueue = a.QueueCount
			rows[i].AskWhale = isWhaleWall(a.Price, a.VolumeLot, a.QueueCount)
		}
	}
	return rows, maxSide
}

func (s *Server) loadOrderBookVM(r *http.Request, isPartial bool) (orderbookVM, error) {
	ticker := strings.ToUpper(strings.TrimSpace(r.URL.Query().Get("ticker")))
	var snapID int64
	if idStr := strings.TrimSpace(r.URL.Query().Get("snapshot_id")); idStr != "" {
		snapID, _ = strconv.ParseInt(idStr, 10, 64)
	}

	vm := orderbookVM{
		Title:     "Order Book",
		Nav:       "orderbook",
		Ticker:    ticker,
		IsPartial: isPartial,
	}
	if s.deps.OrderBook == nil {
		return vm, nil
	}

	snaps, err := s.deps.OrderBook.ListSnapshots(r.Context(), ticker, 25)
	if err != nil {
		return vm, err
	}
	vm.Snapshots = snaps

	snap, err := s.deps.OrderBook.GetSnapshotWithLevels(r.Context(), ticker, snapID)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return vm, nil
		}
		return vm, err
	}
	vm.Snapshot = snap
	if vm.Ticker == "" && snap != nil {
		vm.Ticker = snap.Ticker
	}
	vm.Ladder, vm.MaxBidLot, vm.MaxAskLot = buildLadderRows(snap.Levels)
	return vm, nil
}

func buildLadderRows(levels []domain.OrderBookLevel) ([]LadderRow, int64, int64) {
	var bids, asks []domain.OrderBookLevel
	var maxBid, maxAsk int64
	for _, lv := range levels {
		switch lv.Side {
		case domain.SideBid:
			bids = append(bids, lv)
			if lv.VolumeLot > maxBid {
				maxBid = lv.VolumeLot
			}
		case domain.SideAsk:
			asks = append(asks, lv)
			if lv.VolumeLot > maxAsk {
				maxAsk = lv.VolumeLot
			}
		}
	}

	n := len(bids)
	if len(asks) > n {
		n = len(asks)
	}
	rows := make([]LadderRow, n)
	for i := 0; i < n; i++ {
		if i < len(bids) {
			rows[i].HasBid = true
			rows[i].BidQueue = bids[i].QueueCount
			rows[i].BidLot = bids[i].VolumeLot
			rows[i].BidPrice = bids[i].Price
		}
		if i < len(asks) {
			rows[i].HasAsk = true
			rows[i].AskPrice = asks[i].Price
			rows[i].AskLot = asks[i].VolumeLot
			rows[i].AskQueue = asks[i].QueueCount
		}
	}
	if maxAsk > maxBid {
		maxBid = maxAsk
	} else {
		maxAsk = maxBid
	}
	return rows, maxBid, maxAsk
}

func (s *Server) handleTickers(w http.ResponseWriter, r *http.Request) {
	vm, err := s.loadTickersVM(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.renderPage(w, "tickers", vm)
}

func (s *Server) handleTickersPartial(w http.ResponseWriter, r *http.Request) {
	vm, err := s.loadTickersVM(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.renderPartial(w, "tickers_table_partial", vm)
}

func (s *Server) loadTickersVM(r *http.Request) (tickersVM, error) {
	q := r.URL.Query()
	page := parsePositiveInt(q.Get("page"), 1)
	const pageSize = 50
	sortBy := strings.ToLower(strings.TrimSpace(q.Get("sort_by")))
	if sortBy == "" {
		sortBy = "ticker"
	}
	sortDir := strings.ToLower(strings.TrimSpace(q.Get("sort_dir")))
	if sortDir != "desc" {
		sortDir = "asc"
	}
	status := strings.ToUpper(strings.TrimSpace(q.Get("status")))
	if status == "" {
		status = "ALL"
	}

	filter := domain.TickerFilter{
		Search:  strings.TrimSpace(q.Get("search")),
		Status:  status,
		SortBy:  sortBy,
		SortDir: sortDir,
		Limit:   pageSize,
		Offset:  (page - 1) * pageSize,
	}

	vm := tickersVM{
		Title:  "Master Tickers",
		Nav:    "tickers",
		Filter: filter,
		Page:   page,
	}
	if s.deps.Tickers != nil {
		rows, total, err := s.deps.Tickers.List(r.Context(), filter)
		if err != nil {
			return vm, err
		}
		vm.Tickers = rows
		vm.Total = total
		vm.HasPrev = page > 1
		vm.HasNext = int64(page*pageSize) < total
	}
	return vm, nil
}

func (s *Server) handleTokenGet(w http.ResponseWriter, r *http.Request) {
	vm := tokenVM{
		Title: "Auth Token",
		Nav:   "token",
		Token: domain.TokenStatus{Status: domain.AuthStatusExpired},
	}
	if s.deps.Tokens != nil {
		st, err := s.deps.Tokens.Status(r.Context())
		if err == nil && st != nil {
			vm.Token = *st
		}
	}
	s.renderPage(w, "token", vm)
}

func (s *Server) handleTokenPost(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, "invalid form submission", http.StatusBadRequest)
		return
	}
	access := strings.TrimSpace(r.FormValue("access_token"))
	refresh := strings.TrimSpace(r.FormValue("refresh_token"))

	vm := tokenVM{
		Title: "Auth Token",
		Nav:   "token",
		Token: domain.TokenStatus{Status: domain.AuthStatusExpired},
	}

	if s.deps.Tokens == nil {
		vm.IsError = true
		vm.Message = "Token provider not configured"
	} else if err := s.deps.Tokens.SetToken(r.Context(), access, refresh); err != nil {
		vm.IsError = true
		vm.Message = err.Error()
	} else {
		vm.Message = "Token updated in PostgreSQL successfully."
	}

	if s.deps.Tokens != nil {
		if st, err := s.deps.Tokens.Status(r.Context()); err == nil && st != nil {
			vm.Token = *st
		}
	}

	if strings.EqualFold(r.Header.Get("HX-Request"), "true") {
		s.renderPartial(w, "token_status_partial", vm)
		return
	}
	s.renderPage(w, "token", vm)
}

func parsePositiveInt(raw string, def int) int {
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n < 1 {
		return def
	}
	return n
}

func parseNonNegativeInt(raw string, def int) int {
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n < 0 {
		return def
	}
	return n
}

func parseBoolParam(raw string) bool {
	s := strings.ToLower(strings.TrimSpace(raw))
	return s == "true" || s == "1" || s == "on" || s == "yes"
}
