package web

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"

	"stockbit-capture/internal/domain"
)

type fakeWebStore struct {
	tokenStatus   domain.TokenStatus
	lastSetTok    string
	lastBroksumF  domain.BroksumFilter
	lastLogF      domain.LogFilter
	lastTickerF   domain.TickerFilter
	lastTrendReq  string
}

func (f *fakeWebStore) GetDashboardStats(_ context.Context) (domain.DashboardStats, error) {
	now := time.Now().UTC()
	return domain.DashboardStats{
		ActiveTickers:     8,
		LatestDate:        "2026-11-23",
		LatestDone:        8,
		TotalBroksumRows:  120,
		LatestOrderBookAt: &now,
	}, nil
}

func (f *fakeWebStore) GetRecentDateProgress(_ context.Context, _ int) ([]domain.DateProgress, error) {
	return []domain.DateProgress{
		{TradeDate: time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC), DataType: domain.DataTypeBroksum, Total: 8, Done: 8},
	}, nil
}

func (f *fakeWebStore) QueryLogs(_ context.Context, flt domain.LogFilter) ([]domain.CaptureLog, int64, error) {
	f.lastLogF = flt
	return []domain.CaptureLog{
		{TradeDate: time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC), Ticker: "BUMI", DataType: domain.DataTypeBroksum, Status: domain.StatusDone, AttemptCount: 1, RowCount: 42},
	}, 1, nil
}

func (f *fakeWebStore) GetByTickerAndDate(ctx context.Context, ticker, tradeDate string) ([]domain.BrokerSummary, []domain.BrokerSummary, error) {
	return f.QueryBroksum(ctx, domain.BroksumFilter{Ticker: ticker, TradeDate: tradeDate, SortBy: "value", SortDir: "desc"})
}

func (f *fakeWebStore) QueryBroksum(_ context.Context, flt domain.BroksumFilter) ([]domain.BrokerSummary, []domain.BrokerSummary, error) {
	f.lastBroksumF = flt
	buys := []domain.BrokerSummary{
		{BrokerCode: "AK", BrokerType: "Asing", Lot: 2452322, Value: decimal.RequireFromString("31700200800.00"), GrossValue: decimal.RequireFromString("51757588900.00"), AvgPrice: decimal.RequireFromString("126.2369"), Freq: 3475},
	}
	sells := []domain.BrokerSummary{
		{BrokerCode: "ZP", BrokerType: "Asing", Lot: 2036391, Value: decimal.RequireFromString("25545129400.00"), GrossValue: decimal.RequireFromString("29356174800.00"), AvgPrice: decimal.RequireFromString("125.4610"), Freq: 1955},
	}
	return buys, sells, nil
}

func (f *fakeWebStore) GetAvailableDates(_ context.Context, _ string, _ int) ([]string, error) {
	return []string{"2026-11-23", "2026-11-18"}, nil
}

func (f *fakeWebStore) GetMarketOverview(_ context.Context, _ int) (domain.MarketBroksumOverview, error) {
	return domain.MarketBroksumOverview{
		TradeDate:       "2026-11-23",
		TickersCovered:  826,
		TotalBuyValue:   decimal.RequireFromString("4028718995100.00"),
		TotalSellValue:  decimal.RequireFromString("4028718995100.00"),
		TotalBuyLot:     150000000,
		ForeignNetValue: decimal.RequireFromString("255988708900.00"),
		TopActive: []domain.TickerFlowSummary{
			{Ticker: "BBCA", CompanyName: "Bank Central Asia Tbk", TradeDate: "2026-11-23", BuyValue: decimal.RequireFromString("723863252500.00"), ForeignNet: decimal.RequireFromString("256519842500.00"), TopBuyer: "AK", BrokerCount: 45},
		},
		TopForeignBuy: []domain.TickerFlowSummary{
			{Ticker: "BBCA", TradeDate: "2026-11-23", ForeignNet: decimal.RequireFromString("256519842500.00"), TopBuyer: "AK"},
		},
		TopForeignSell: []domain.TickerFlowSummary{
			{Ticker: "BBNI", TradeDate: "2026-11-23", ForeignNet: decimal.RequireFromString("-34323044000.00"), TopSeller: "ZP"},
		},
	}, nil
}

func (f *fakeWebStore) GetEmitterTrend(_ context.Context, ticker string, _ bool, _ string) (*domain.EmitterTrend, error) {
	if ticker == "" {
		ticker = "BBCA"
	}
	f.lastTrendReq = ticker
	return &domain.EmitterTrend{
		Ticker:         ticker,
		CompanyName:    "Bank Central Asia Tbk",
		LatestDate:     "2026-11-23",
		DaysCount:      2,
		TotalBuyValue:  decimal.RequireFromString("723863252500.00"),
		ForeignNet:     decimal.RequireFromString("256519842500.00"),
		LatestAvgPrice: decimal.RequireFromString("5800"),
		PriceChangePct: 1.5,
		Points: []domain.EmitterTrendPoint{
			{
				TradeDate:        "2026-11-18",
				BuyValue:         decimal.RequireFromString("600000000000"),
				SellValue:        decimal.RequireFromString("600000000000"),
				Top5BuyValue:     decimal.RequireFromString("420000000000"),
				Top5SellValue:    decimal.RequireFromString("390000000000"),
				ForeignBuyValue:  decimal.RequireFromString("310000000000"),
				ForeignSellValue: decimal.RequireFromString("250000000000"),
				AvgPrice:         decimal.RequireFromString("5714"),
			},
			{
				TradeDate:        "2026-11-23",
				BuyValue:         decimal.RequireFromString("723863252500"),
				SellValue:        decimal.RequireFromString("723863252500"),
				Top5BuyValue:     decimal.RequireFromString("510000000000"),
				Top5SellValue:    decimal.RequireFromString("480000000000"),
				ForeignBuyValue:  decimal.RequireFromString("400000000000"),
				ForeignSellValue: decimal.RequireFromString("143480157500"),
				AvgPrice:         decimal.RequireFromString("5800"),
			},
		},
		TopBuys: []domain.BrokerSummary{
			{BrokerCode: "AK", BrokerType: "Asing", Value: decimal.RequireFromString("95315597500")},
		},
		TopSells: []domain.BrokerSummary{
			{BrokerCode: "ZP", BrokerType: "Asing", Value: decimal.RequireFromString("91764712500")},
		},
	}, nil
}

func (f *fakeWebStore) ListSnapshots(_ context.Context, _ string, _ int) ([]domain.OrderBookSnapshot, error) {
	return []domain.OrderBookSnapshot{
		{ID: 1, Ticker: "BUMI", CapturedAt: time.Now().UTC(), LastPrice: decimal.NewFromInt(126), PrevClose: decimal.NewFromInt(125)},
	}, nil
}

func (f *fakeWebStore) ListLatestPerTicker(_ context.Context, _ int) ([]domain.OrderBookSnapshot, error) {
	return []domain.OrderBookSnapshot{
		{ID: 1, Ticker: "BUMI", CapturedAt: time.Now().UTC(), LastPrice: decimal.NewFromInt(126), PrevClose: decimal.NewFromInt(125), TotalBidLot: 5000, TotalAskLot: 4000},
	}, nil
}

func (f *fakeWebStore) GetSnapshotWithLevels(_ context.Context, _ string, _ int64) (*domain.OrderBookSnapshot, error) {
	return &domain.OrderBookSnapshot{
		ID:          1,
		Ticker:      "BUMI",
		TradeDate:   time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC),
		CapturedAt:  time.Now().UTC(),
		LastPrice:   decimal.NewFromInt(126),
		PrevClose:   decimal.NewFromInt(125),
		TotalBidLot: 5000,
		TotalAskLot: 4000,
		Levels: []domain.OrderBookLevel{
			{Side: domain.SideBid, LevelRank: 1, Price: decimal.NewFromInt(126), VolumeLot: 5000, QueueCount: 12},
			{Side: domain.SideAsk, LevelRank: 1, Price: decimal.NewFromInt(127), VolumeLot: 4000, QueueCount: 9},
		},
	}, nil
}

func (f *fakeWebStore) List(_ context.Context, flt domain.TickerFilter) ([]domain.Ticker, int64, error) {
	f.lastTickerF = flt
	return []domain.Ticker{
		{Ticker: "BUMI", CompanyName: "Bumi Resources Tbk", IsActive: true},
	}, 1, nil
}

func (f *fakeWebStore) GetToken(_ context.Context) (string, error) { return f.lastSetTok, nil }
func (f *fakeWebStore) SetToken(_ context.Context, access, _ string) error {
	f.lastSetTok = access
	f.tokenStatus.Status = domain.AuthStatusActive
	f.tokenStatus.HasAccessToken = true
	return nil
}
func (f *fakeWebStore) MarkExpired(_ context.Context) error { return nil }
func (f *fakeWebStore) TryRefresh(_ context.Context) (string, error) {
	return "", domain.ErrUnauthorized
}
func (f *fakeWebStore) Status(_ context.Context) (*domain.TokenStatus, error) {
	cp := f.tokenStatus
	return &cp, nil
}

type fakeCommandExecutor struct {
	started  []CommandRequest
	canceled bool
	snap     CommandSnapshot
}

func (c *fakeCommandExecutor) Start(req CommandRequest) error {
	c.started = append(c.started, req)
	c.snap = CommandSnapshot{
		Active: &CommandRunRecord{
			ID:          1,
			Action:      req.Action,
			CommandLine: "stockbit-capture " + req.Action,
			Status:      "RUNNING",
			StartedAt:   time.Now(),
			TotalJobs:   10,
		},
		Workers: []WorkerLiveStatus{{WorkerID: 1, State: "FETCHING", Ticker: "BBCA"}},
		Logs:    []string{"[12:00:00] started"},
	}
	return nil
}

func (c *fakeCommandExecutor) Cancel() error {
	c.canceled = true
	if c.snap.Active != nil {
		c.snap.Active.Status = "CANCELED"
	}
	return nil
}

func (c *fakeCommandExecutor) Snapshot() CommandSnapshot {
	return c.snap
}

func TestAllWebRoutesAndHTMXPartials(t *testing.T) {
	store := &fakeWebStore{
		tokenStatus: domain.TokenStatus{
			Provider:      "stockbit",
			Status:        domain.AuthStatusActive,
			TimeRemaining: "1h0m0s",
		},
	}
	cmdExec := &fakeCommandExecutor{}
	srv, err := NewServer(Dependencies{
		Dashboard: store,
		Logs:      store,
		Broksum:   store,
		OrderBook: store,
		Tickers:   store,
		Tokens:    store,
		Commands:  cmdExec,
	})
	if err != nil {
		t.Fatalf("NewServer error: %v", err)
	}

	h := srv.Handler()
	routes := []struct {
		path     string
		contains string
	}{
		{"/", "IDX Market"},
		{"/partials/stats", "Total Broksum Rows"},
		{"/partials/trend?random=1", "BBCA"},
		{"/partials/trend?random=1", `data-trend-mode="turnover"`},
		{"/commands", "Command Runner"},
		{"/partials/command-status", "command-status-panel"},
		{"/logs?row_filter=NON_ZERO&sort_by=row_count&sort_dir=asc", "Capture Logs"},
		{"/partials/logs?row_filter=NON_ZERO&sort_by=row_count&sort_dir=asc", "BUMI"},
		{"/broksum?ticker=BUMI&trade_date=2026-11-18&sort_by=lot&sort_dir=asc&broker_type=Asing", "Top Buyers"},
		{"/partials/broksum?ticker=BUMI&trade_date=2026-11-18&sort_by=lot&sort_dir=asc&broker_type=Asing", "2026-11-18"},
		{"/orderbook?ticker=BUMI", "Order Book Ladder"},
		{"/partials/orderbook?ticker=BUMI", "Bid Price"},
		{"/tickers?status=ACTIVE&sort_by=listed_date&sort_dir=desc", "Master IDX Tickers"},
		{"/partials/tickers?status=ACTIVE&sort_by=listed_date&sort_dir=desc", "Bumi Resources Tbk"},
		{"/token", "Stockbit Auth Token"},
	}

	for _, rt := range routes {
		req := httptest.NewRequest(http.MethodGet, rt.path, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, body=%s", rt.path, rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), rt.contains) {
			t.Fatalf("GET %s missing expected text %q", rt.path, rt.contains)
		}
	}

	if store.lastBroksumF.TradeDate != "2026-11-18" || store.lastBroksumF.SortBy != "lot" || store.lastBroksumF.SortDir != "asc" || store.lastBroksumF.BrokerType != "Asing" {
		t.Fatalf("unexpected broksum filter passed to store: %+v", store.lastBroksumF)
	}
	if store.lastLogF.RowFilter != "NON_ZERO" || store.lastLogF.SortBy != "row_count" || store.lastLogF.SortDir != "asc" {
		t.Fatalf("unexpected log filter passed to store: %+v", store.lastLogF)
	}
	if store.lastTickerF.Status != "ACTIVE" || store.lastTickerF.SortBy != "listed_date" || store.lastTickerF.SortDir != "desc" {
		t.Fatalf("unexpected ticker filter passed to store: %+v", store.lastTickerF)
	}

	// Verify technical pages live inside the System menu dropdown, separate from the Analytics sidebar.
	dashReq := httptest.NewRequest(http.MethodGet, "/", nil)
	dashRec := httptest.NewRecorder()
	h.ServeHTTP(dashRec, dashReq)
	dashHTML := dashRec.Body.String()
	sysIdx := strings.Index(dashHTML, `id="systemMenuDropdown"`)
	mainIdx := strings.Index(dashHTML, `<main`)
	if sysIdx == -1 || mainIdx == -1 || sysIdx > mainIdx {
		t.Fatalf("expected systemMenuDropdown in top header before <main>")
	}
	asideStart := strings.Index(dashHTML, `<aside id="sidebar"`)
	asideEnd := strings.Index(dashHTML, `</aside>`)
	if asideStart == -1 || asideEnd == -1 || asideEnd <= asideStart {
		t.Fatalf("expected sidebar aside element")
	}
	sidebarHTML := dashHTML[asideStart:asideEnd]
	if strings.Contains(sidebarHTML, `href="/logs"`) || strings.Contains(sidebarHTML, `href="/tickers"`) || strings.Contains(sidebarHTML, `href="/token"`) || strings.Contains(sidebarHTML, `href="/commands"`) {
		t.Fatalf("expected technical links (/commands, /logs, /tickers, /token) to be outside main sidebar")
	}

	// Verify /commands defaults Date to empty so broksum daily uses fast PERIOD_LATEST.
	cmdPageReq := httptest.NewRequest(http.MethodGet, "/commands", nil)
	cmdPageRec := httptest.NewRecorder()
	h.ServeHTTP(cmdPageRec, cmdPageReq)
	if !strings.Contains(cmdPageRec.Body.String(), `name="date" value=""`) {
		t.Fatalf("expected empty default date on /commands for fast PERIOD_LATEST")
	}

	// Test POST /commands/run and POST /commands/cancel via HTMX.
	cmdForm := url.Values{
		"action":       {"broksum-backfill"},
		"mode":         {"broker"},
		"from":         {"2026-11-18"},
		"to":           {"2026-11-18"},
		"tickers":      {"BBCA"},
		"recheck_zero": {"on"},
		"workers":      {"2"},
	}
	cmdReq := httptest.NewRequest(http.MethodPost, "/commands/run", strings.NewReader(cmdForm.Encode()))
	cmdReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	cmdReq.Header.Set("HX-Request", "true")
	cmdRec := httptest.NewRecorder()
	h.ServeHTTP(cmdRec, cmdReq)
	if cmdRec.Code != http.StatusOK || len(cmdExec.started) != 1 || !cmdExec.started[0].RecheckZero || cmdExec.started[0].Mode != "broker" {
		t.Fatalf("POST /commands/run failed: code=%d started=%+v", cmdRec.Code, cmdExec.started)
	}

	cancelReq := httptest.NewRequest(http.MethodPost, "/commands/cancel", nil)
	cancelReq.Header.Set("HX-Request", "true")
	cancelRec := httptest.NewRecorder()
	h.ServeHTTP(cancelRec, cancelReq)
	if cancelRec.Code != http.StatusOK || !cmdExec.canceled {
		t.Fatalf("POST /commands/cancel failed: code=%d canceled=%v", cancelRec.Code, cmdExec.canceled)
	}

	// Test POST /token via HTMX.
	hdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256"}`))
	payBytes, _ := json.Marshal(map[string]int64{"exp": time.Now().Add(time.Hour).Unix()})
	jwtTok := hdr + "." + base64.RawURLEncoding.EncodeToString(payBytes) + ".sig"

	form := url.Values{"access_token": {jwtTok}}
	req := httptest.NewRequest(http.MethodPost, "/token", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("HX-Request", "true")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("POST /token status = %d", rec.Code)
	}
	if store.lastSetTok != jwtTok {
		t.Fatalf("SetToken not called with posted JWT")
	}
	if !strings.Contains(rec.Body.String(), "Token updated in PostgreSQL successfully") {
		t.Fatalf("unexpected POST /token response: %s", rec.Body.String())
	}
}
