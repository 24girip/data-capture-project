package web

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/shopspring/decimal"

	"stockbit-capture/internal/domain"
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
	Title          string
	Nav            string
	Ticker         string
	TradeDate      string
	Filter         domain.BroksumFilter
	Dates          []string
	HasTickerDates bool
	Buys           []domain.BrokerSummary
	Sells          []domain.BrokerSummary
	TotalBuyValue  decimal.Decimal
	TotalSellValue decimal.Decimal
	TotalBuyLot    int64
	TotalSellLot   int64
	ForeignNet     decimal.Decimal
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
	vm, err := s.loadBroksumVM(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.renderPage(w, "broksum", vm)
}

func (s *Server) handleBroksumPartial(w http.ResponseWriter, r *http.Request) {
	vm, err := s.loadBroksumVM(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.renderPartial(w, "broksum_table_partial", vm)
}

func (s *Server) loadBroksumVM(r *http.Request) (broksumVM, error) {
	q := r.URL.Query()
	ticker := strings.ToUpper(strings.TrimSpace(q.Get("ticker")))
	if ticker == "" {
		ticker = "BUMI"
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
	}
	return vm, nil
}

func (s *Server) handleOrderBook(w http.ResponseWriter, r *http.Request) {
	vm, err := s.loadOrderBookVM(r, false)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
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
