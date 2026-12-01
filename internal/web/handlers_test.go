package web

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"

	"stockbit-capture/internal/domain"
	"stockbit-capture/internal/worker"
)

type fakeWebStore struct {
	tokenStatus     domain.TokenStatus
	lastSetTok      string
	lastBroksumF    domain.BroksumFilter
	lastDoneDetailF domain.DoneDetailFilter
	lastLogF        domain.LogFilter
	lastTickerF     domain.TickerFilter
	lastTrendReq    string
	lastOBAtTicker  string
	lastOBAtTime    time.Time
	tapeStates      map[string]domain.TapeCaptureState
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

func (f *fakeWebStore) GetSnapshotAtOrBefore(_ context.Context, ticker string, targetTime time.Time) (*domain.OrderBookSnapshot, error) {
	f.lastOBAtTicker = ticker
	f.lastOBAtTime = targetTime
	return &domain.OrderBookSnapshot{
		ID:           7,
		Ticker:       ticker,
		TradeDate:    time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
		CapturedAt:   targetTime,
		LastPrice:    decimal.NewFromInt(6075),
		PrevClose:    decimal.NewFromInt(5950),
		OpenPrice:    decimal.NewFromInt(6050),
		HighPrice:    decimal.NewFromInt(6075),
		LowPrice:     decimal.NewFromInt(5950),
		ARAPrice:     decimal.NewFromInt(7275),
		ARBPrice:     decimal.NewFromInt(5650),
		AvgPrice:     decimal.NewFromInt(6037),
		VolumeLot:    1431388,
		ValueIDR:     decimal.NewFromInt(864127680000),
		Freq:         33979,
		ForeignBuy:   decimal.NewFromInt(730537955000),
		ForeignSell:  decimal.NewFromInt(310052765000),
		TotalBidLot:  367573,
		TotalAskLot:  910231,
		TotalBidFreq: 5979,
		TotalAskFreq: 12374,
		Levels: []domain.OrderBookLevel{
			{Side: domain.SideBid, LevelRank: 1, Price: decimal.NewFromInt(6025), VolumeLot: 26424, QueueCount: 116},
			{Side: domain.SideAsk, LevelRank: 1, Price: decimal.NewFromInt(6050), VolumeLot: 101833, QueueCount: 1088},
		},
	}, nil
}

func (f *fakeWebStore) List(_ context.Context, flt domain.TickerFilter) ([]domain.Ticker, int64, error) {
	f.lastTickerF = flt
	return []domain.Ticker{
		{Ticker: "BUMI", CompanyName: "Bumi Resources Tbk", IsActive: true},
	}, 1, nil
}

func (f *fakeWebStore) QueryDoneDetails(_ context.Context, flt domain.DoneDetailFilter) ([]domain.DoneDetail, int64, error) {
	f.lastDoneDetailF = flt
	return []domain.DoneDetail{
		{
			TradeDate:    time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC),
			Ticker:       "BUMI",
			TradeNumber:  "900012345",
			TradeTime:    "15:59:52",
			Price:        decimal.NewFromInt(126),
			Lot:          decimal.NewFromInt(1250),
			Value:        decimal.NewFromInt(15750000),
			ChangeText:   "+1.61%",
			Action:       domain.ActionBuy,
			MarketBoard:  "RG",
			BuyerBroker:  "AK",
			BuyerType:    "Asing",
			SellerBroker: "ZP",
			SellerType:   "Asing",
		},
	}, 1, nil
}

func (f *fakeWebStore) GetSummary(_ context.Context, _ domain.DoneDetailFilter) (domain.DoneDetailSummary, error) {
	return domain.DoneDetailSummary{
		TotalTrades: 1,
		TotalLot:    decimal.NewFromInt(1250),
		TotalValue:  decimal.NewFromInt(15750000),
		VWAP:        decimal.NewFromInt(126),
		HakaLot:     decimal.NewFromInt(1250),
		HakaValue:   decimal.NewFromInt(15750000),
		HakaTrades:  1,
		HighPrice:   decimal.NewFromInt(126),
		LowPrice:    decimal.NewFromInt(126),
		LastPrice:   decimal.NewFromInt(126),
		PriceBuckets: []domain.DoneDetailPriceBucket{
			{Price: decimal.NewFromInt(126), BuyLot: decimal.NewFromInt(1250), TotalLot: decimal.NewFromInt(1250), TotalValue: decimal.NewFromInt(15750000), TradeCount: 1},
		},
		MaxBucketLot: decimal.NewFromInt(1250),
	}, nil
}

func (f *fakeWebStore) CountByTickerAndDate(_ context.Context, _, _ string) (int64, error) {
	return 1, nil
}

func (f *fakeWebStore) GetTapeCaptureState(_ context.Context, ticker, tradeDate string) (domain.TapeCaptureState, error) {
	if f.tapeStates != nil {
		if st, ok := f.tapeStates[tradeDate+"|"+ticker]; ok {
			return st, nil
		}
	}
	return domain.TapeCaptureState{LogStatus: domain.StatusDone, RowCount: 1}, nil
}

type fakeTradeBookWebStore struct{}

func (f *fakeTradeBookWebStore) GetSummary(_ context.Context, ticker, tradeDate string) (domain.TradeBookSummary, error) {
	dt, _ := time.Parse("2006-01-02", tradeDate)
	return domain.TradeBookSummary{
		PrevClose:   decimal.NewFromInt(125),
		VWAP:        decimal.NewFromInt(126),
		HighPrice:   decimal.NewFromInt(127),
		LowPrice:    decimal.NewFromInt(126),
		TotalLot:    decimal.NewFromInt(1250),
		TotalValue:  decimal.NewFromInt(15750000),
		TotalFreq:   12,
		BuyLot:      decimal.NewFromInt(800),
		BuyValue:    decimal.NewFromInt(10080000),
		BuyFreq:     7,
		SellLot:     decimal.NewFromInt(450),
		SellValue:   decimal.NewFromInt(5670000),
		SellFreq:    5,
		MaxLevelLot: decimal.NewFromInt(1250),
		Levels: []domain.TradeBookLevel{
			{
				TradeDate:  dt,
				Ticker:     ticker,
				Price:      decimal.NewFromInt(126),
				PrevClose:  decimal.NewFromInt(125),
				BuyLot:     decimal.NewFromInt(800),
				BuyFreq:    7,
				BuyValue:   decimal.NewFromInt(10080000),
				SellLot:    decimal.NewFromInt(450),
				SellFreq:   5,
				SellValue:  decimal.NewFromInt(5670000),
				TotalLot:   decimal.NewFromInt(1250),
				TotalFreq:  12,
				TotalValue: decimal.NewFromInt(15750000),
			},
		},
	}, nil
}

func (f *fakeTradeBookWebStore) GetAvailableDates(_ context.Context, _ string, _ int) ([]string, error) {
	return []string{"2026-11-23", "2026-11-18"}, nil
}

func (f *fakeTradeBookWebStore) CountByTickerAndDate(_ context.Context, _, _ string) (int64, error) {
	return 1, nil
}

type fakeTapeLoader struct {
	enqueued []string
	statuses map[string]TapeJobStatus
}

func (l *fakeTapeLoader) Enqueue(tradeDate, ticker string) (TapeJobStatus, error) {
	key := tradeDate + "|" + ticker
	l.enqueued = append(l.enqueued, key)
	st := TapeJobStatus{
		Key:       key,
		Ticker:    ticker,
		TradeDate: tradeDate,
		Status:    "QUEUED",
		QueuePos:  1,
	}
	if l.statuses == nil {
		l.statuses = make(map[string]TapeJobStatus)
	}
	l.statuses[key] = st
	return st, nil
}

func (l *fakeTapeLoader) Status(tradeDate, ticker string) TapeJobStatus {
	if l.statuses != nil {
		if st, ok := l.statuses[tradeDate+"|"+ticker]; ok {
			return st
		}
	}
	return TapeJobStatus{Status: "IDLE"}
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
	tbStore := &fakeTradeBookWebStore{}
	tapeLoader := &fakeTapeLoader{}
	srv, err := NewServer(Dependencies{
		Dashboard:  store,
		Logs:       store,
		Broksum:    store,
		OrderBook:  store,
		Tickers:    store,
		DoneDetail: store,
		TradeBook:  tbStore,
		Tokens:     store,
		Commands:   cmdExec,
		Tape:       tapeLoader,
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
		{"/broksum?ticker=BUMI&trade_date=2026-11-18&sort_by=lot&sort_dir=asc&broker_type=Asing", "Bumi Resources Tbk"},
		{"/broksum?ticker=BUMI&trade_date=2026-11-18", "/done-details?ticker=BUMI&trade_date=2026-11-18&broker=AK&broker_side=BUY"},
		{"/broksum?ticker=BUMI&trade_date=2026-11-18", "/done-details?ticker=BUMI&trade_date=2026-11-18&broker=ZP&broker_side=SELL"},
		{"/partials/broksum?ticker=BUMI&trade_date=2026-11-18&sort_by=lot&sort_dir=asc&broker_type=Asing", "hx-swap-oob=\"true\""},
		{"/orderbook?ticker=BUMI", "source: el"},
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

	// Verify Done Details routes, Trade Book primary view, and Collapsible Tape drawer states.
	ddRoutes := []struct {
		path     string
		contains string
	}{
		{"/done-details?ticker=BUMI&trade_date=2026-11-23&broker=AK&broker_side=BUY&min_lot=100", "Trade Book (Price Diary)"},
		{"/done-details?ticker=BUMI&trade_date=2026-11-23&broker=AK&broker_side=BUY", "Running Trade Tape (Tick-by-Tick)"},
		{"/done-details?ticker=BUMI&trade_date=2026-11-23&broker=AK&broker_side=BUY", "Archived (1 ticks)"},
		{"/partials/done-details?ticker=BUMI&trade_date=2026-11-23&broker=AK&broker_side=BUY&min_lot=100", `hx-swap-oob="true"`},
		{"/partials/done-details/tape?ticker=BUMI&trade_date=2026-11-23&broker=AK&broker_side=BUY&min_lot=100", `id="tape-live-region"`},
	}
	for _, rt := range ddRoutes {
		req := httptest.NewRequest(http.MethodGet, rt.path, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), rt.contains) {
			t.Fatalf("GET %s failed: code=%d missing %q", rt.path, rec.Code, rt.contains)
		}
	}
	if store.lastDoneDetailF.BrokerCode != "AK" || store.lastDoneDetailF.BrokerSide != "BUY" || store.lastDoneDetailF.MinLot != 100 {
		t.Fatalf("unexpected done-detail filter passed to store: %+v", store.lastDoneDetailF)
	}

	// Verify EXPIRED vs ELIGIBLE + POST /done-details/tape/load states.
	wibLoc, _ := time.LoadLocation("Asia/Jakarta")
	if wibLoc == nil {
		wibLoc = time.FixedZone("WIB", 7*3600)
	}
	todayStr := time.Now().In(wibLoc).Format("2006-01-02")
	store.tapeStates = map[string]domain.TapeCaptureState{
		todayStr + "|BUMI":   {LogStatus: ""},
		"2026-10-01|BUMI":    {LogStatus: ""},
	}
	eligReq := httptest.NewRequest(http.MethodGet, "/done-details?ticker=BUMI&trade_date="+todayStr, nil)
	eligRec := httptest.NewRecorder()
	h.ServeHTTP(eligRec, eligReq)
	if !strings.Contains(eligRec.Body.String(), "Load Tape from Stockbit") {
		t.Fatalf("expected Load Tape from Stockbit button for eligible uncaptured date %s", todayStr)
	}

	expReq := httptest.NewRequest(http.MethodGet, "/done-details?ticker=BUMI&trade_date=2026-10-01", nil)
	expRec := httptest.NewRecorder()
	h.ServeHTTP(expRec, expReq)
	if !strings.Contains(expRec.Body.String(), "Retention Expired") {
		t.Fatalf("expected Retention Expired state for historical uncaptured date")
	}

	loadForm := url.Values{"ticker": {"BUMI"}, "trade_date": {todayStr}}
	loadReq := httptest.NewRequest(http.MethodPost, "/done-details/tape/load", strings.NewReader(loadForm.Encode()))
	loadReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	loadRec := httptest.NewRecorder()
	h.ServeHTTP(loadRec, loadReq)
	if loadRec.Code != http.StatusOK || len(tapeLoader.enqueued) != 1 || !strings.Contains(loadRec.Body.String(), `hx-trigger="every 4s"`) {
		t.Fatalf("POST /done-details/tape/load failed: code=%d enq=%v body=%s", loadRec.Code, tapeLoader.enqueued, loadRec.Body.String())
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

	// Verify /commands defaults Date to empty, Ticker Scope to specific (not --all), Mock unchecked, and omits done-detail-capture.
	cmdPageReq := httptest.NewRequest(http.MethodGet, "/commands", nil)
	cmdPageRec := httptest.NewRecorder()
	h.ServeHTTP(cmdPageRec, cmdPageReq)
	cmdHTML := cmdPageRec.Body.String()
	if !strings.Contains(cmdHTML, `name="date" value=""`) {
		t.Fatalf("expected empty default date on /commands for fast PERIOD_LATEST")
	}
	if strings.Contains(cmdHTML, `value="done-detail-capture"`) {
		t.Fatalf("expected done-detail-capture to be removed from /commands")
	}
	if !strings.Contains(cmdHTML, `broksum daily (fast broker + top-N trade book)`) {
		t.Fatalf("expected fast broksum daily option on /commands")
	}
	if !strings.Contains(cmdHTML, `<option value="specific" selected>`) || !strings.Contains(cmdHTML, `id="cmd-all-tickers" name="all_tickers" value="on" disabled`) {
		t.Fatalf("expected Ticker Scope to default to specific tickers with all_tickers disabled")
	}
	if strings.Contains(cmdHTML, `name="mock" checked`) {
		t.Fatalf("expected mock checkbox to be unchecked by default")
	}
	if !strings.Contains(cmdHTML, `id="cmd-preview"`) {
		t.Fatalf("expected live command preview element on /commands")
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

func TestDashboardEmptyTrendRendersCleanly(t *testing.T) {
	srv, err := NewServer(Dependencies{})
	if err != nil {
		t.Fatalf("NewServer error: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET / on empty deps status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "Emitter Trends") {
		t.Fatalf("expected Emitter Trends fallback on empty dashboard")
	}
}

func TestBuildCommandSpecStructuring(t *testing.T) {
	cases := []struct {
		name           string
		req            CommandRequest
		defaultWorkers int
		wantCmd        string
		wantAll        bool
		wantTickers    string
		wantErr        bool
	}{
		{
			name:           "done-detail-capture removed from web command runner",
			req:            CommandRequest{Action: "done-detail-capture", Tickers: "BBCA"},
			defaultWorkers: 7,
			wantErr:        true,
		},
		{
			name:           "orderbook explicit tickers override stale all_tickers",
			req:            CommandRequest{Action: "orderbook-capture", Tickers: "bumi, bbca", AllTickers: true, IgnoreMarketHours: true, IntervalSec: 30},
			defaultWorkers: 6,
			wantCmd:        "stockbit-capture orderbook capture --tickers BUMI,BBCA --workers 6 --interval 30s --ignore-market-hours",
			wantAll:        false,
			wantTickers:    "BUMI,BBCA",
		},
		{
			name:           "orderbook explicit all when no tickers",
			req:            CommandRequest{Action: "orderbook-capture", AllTickers: true},
			defaultWorkers: 6,
			wantCmd:        "stockbit-capture orderbook capture --all --workers 6",
			wantAll:        true,
		},
		{
			name:           "unified capture normalizes csv",
			req:            CommandRequest{Action: "capture", Tickers: "bbca, bmri", Date: "2026-12-01"},
			defaultWorkers: 6,
			wantCmd:        "stockbit-capture capture --workers 6 --date 2026-12-01 --tickers BBCA,BMRI",
			wantTickers:    "BBCA,BMRI",
		},
		{
			name:           "broksum daily normalizes csv without spaces",
			req:            CommandRequest{Action: "broksum-daily", Tickers: "bbca, bmri", Date: "2026-11-30"},
			defaultWorkers: 6,
			wantCmd:        "stockbit-capture broksum daily --workers 6 --date 2026-11-30 --tickers BBCA,BMRI",
			wantTickers:    "BBCA,BMRI",
		},
		{
			name:           "unified capture with skip-trade-book",
			req:            CommandRequest{Action: "capture", SkipTradeBook: true},
			defaultWorkers: 6,
			wantCmd:        "stockbit-capture capture --workers 6 --skip-trade-book",
		},
		{
			name:           "broksum daily with trade-book-wait",
			req:            CommandRequest{Action: "broksum-daily", TradeBookWait: true},
			defaultWorkers: 6,
			wantCmd:        "stockbit-capture broksum daily --workers 6 --trade-book-wait",
		},
		{
			name:           "broksum retry with trade-book-wait",
			req:            CommandRequest{Action: "broksum-retry", Date: "2026-11-03", TradeBookWait: true},
			defaultWorkers: 6,
			wantCmd:        "stockbit-capture broksum retry --workers 6 --date 2026-11-03 --trade-book-wait",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd, normReq, _, _, _, err := buildCommandSpec(tc.req, tc.defaultWorkers)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got cmd=%q", cmd)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if cmd != tc.wantCmd {
				t.Fatalf("cmd = %q, want %q", cmd, tc.wantCmd)
			}
			if normReq.AllTickers != tc.wantAll || normReq.Tickers != tc.wantTickers {
				t.Fatalf("normReq all=%v tickers=%q, want all=%v tickers=%q", normReq.AllTickers, normReq.Tickers, tc.wantAll, tc.wantTickers)
			}
		})
	}
}

type fakeLazyTradeBookStore struct {
	loaded bool
}

func (f *fakeLazyTradeBookStore) GetSummary(_ context.Context, ticker, tradeDate string) (domain.TradeBookSummary, error) {
	if !f.loaded {
		return domain.TradeBookSummary{}, nil
	}
	return (&fakeTradeBookWebStore{}).GetSummary(context.Background(), ticker, tradeDate)
}

func (f *fakeLazyTradeBookStore) GetAvailableDates(_ context.Context, _ string, _ int) ([]string, error) {
	return []string{"2026-11-30"}, nil
}

func (f *fakeLazyTradeBookStore) CountByTickerAndDate(_ context.Context, _, _ string) (int64, error) {
	if !f.loaded {
		return 0, nil
	}
	return 1, nil
}

type fakeTradeBookLazyLoader struct {
	store *fakeLazyTradeBookStore
	err   error
	calls int
}

func (l *fakeTradeBookLazyLoader) EnsureLoaded(_ context.Context, _, _ string) (bool, error) {
	l.calls++
	if l.err != nil {
		return false, l.err
	}
	l.store.loaded = true
	return true, nil
}

func TestDoneDetailsLazyLoadsTradeBookAndHandlesErrorGracefully(t *testing.T) {
	tbStore := &fakeLazyTradeBookStore{}
	loader := &fakeTradeBookLazyLoader{store: tbStore}
	srv, err := NewServer(Dependencies{
		TradeBook:       tbStore,
		TradeBookLoader: loader,
	})
	if err != nil {
		t.Fatalf("NewServer error: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/done-details?ticker=ACST&trade_date=2026-11-30", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /done-details lazy load status = %d, body = %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if loader.calls != 1 {
		t.Fatalf("expected 1 lazy loader call, got %d", loader.calls)
	}
	if !strings.Contains(body, "Loaded on demand") || !strings.Contains(body, "1 price levels") {
		t.Fatalf("expected lazy-loaded badge and refreshed TradeBook levels in body")
	}

	// Second request sees cached levels and must not invoke lazy loader again.
	rec2 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec2, req)
	if loader.calls != 1 {
		t.Fatalf("expected cached hit without calling lazy loader again, got %d calls", loader.calls)
	}

	// Upstream error renders HTTP 200 with a soft non-blocking notice.
	errStore := &fakeLazyTradeBookStore{}
	errLoader := &fakeTradeBookLazyLoader{store: errStore, err: errors.New("soft throttle")}
	srvErr, err := NewServer(Dependencies{
		TradeBook:       errStore,
		TradeBookLoader: errLoader,
	})
	if err != nil {
		t.Fatalf("NewServer err case: %v", err)
	}
	recErr := httptest.NewRecorder()
	srvErr.Handler().ServeHTTP(recErr, req)
	if recErr.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200 on lazy load error, got %d", recErr.Code)
	}
	if !strings.Contains(recErr.Body.String(), "On-demand Trade Book load skipped") {
		t.Fatalf("expected soft notice on lazy load failure")
	}
}

type fakeLiveOrderBook struct {
	open         bool
	registered   []string
	unregistered []string
	pinned       []string
	cached       map[string]worker.LiveBookEntry
}

func (f *fakeLiveOrderBook) Register(ticker string) bool {
	f.registered = append(f.registered, ticker)
	return true
}

func (f *fakeLiveOrderBook) Unregister(ticker string) {
	f.unregistered = append(f.unregistered, ticker)
}

func (f *fakeLiveOrderBook) GetCached(ticker string) (worker.LiveBookEntry, bool) {
	e, ok := f.cached[ticker]
	return e, ok
}

func (f *fakeLiveOrderBook) IsMarketOpen() bool {
	return f.open
}

func (f *fakeLiveOrderBook) PinSnapshot(_ context.Context, ticker string) (int64, error) {
	if !f.open {
		return 0, errors.New("market closed")
	}
	f.pinned = append(f.pinned, ticker)
	return 99, nil
}

func TestMultiCardOrderBookRoutesAndTimeTravel(t *testing.T) {
	store := &fakeWebStore{}
	wib := time.FixedZone("WIB", 7*3600)
	live := &fakeLiveOrderBook{
		open: true,
		cached: map[string]worker.LiveBookEntry{
			"BBCA": {
				LastFetchedAt: time.Date(2026, 12, 1, 10, 15, 0, 0, wib),
				Snapshot: &domain.OrderBookSnapshot{
					Ticker:       "BBCA",
					TradeDate:    time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
					CapturedAt:   time.Date(2026, 12, 1, 10, 15, 0, 0, wib),
					LastPrice:    decimal.NewFromInt(6075),
					PrevClose:    decimal.NewFromInt(5950),
					OpenPrice:    decimal.NewFromInt(6050),
					HighPrice:    decimal.NewFromInt(6075),
					LowPrice:     decimal.NewFromInt(5950),
					ARAPrice:     decimal.NewFromInt(7275),
					ARBPrice:     decimal.NewFromInt(5650),
					AvgPrice:     decimal.NewFromInt(6037),
					VolumeLot:    1431388,
					ValueIDR:     decimal.NewFromInt(864127680000),
					Freq:         33979,
					ForeignBuy:   decimal.NewFromInt(730537955000),
					ForeignSell:  decimal.NewFromInt(310052765000),
					TotalBidLot:  367573,
					TotalAskLot:  910231,
					TotalBidFreq: 5979,
					TotalAskFreq: 12374,
					IEP:          decimal.NewFromInt(6075),
					IEV:          25004,
					Levels: []domain.OrderBookLevel{
						// Whale wall: 26424 / 116 = 227 lot/freq >= 200 and avg IDR = 137M >= 100M
						{Side: domain.SideBid, LevelRank: 1, Price: decimal.NewFromInt(6025), VolumeLot: 26424, QueueCount: 116},
						{Side: domain.SideAsk, LevelRank: 1, Price: decimal.NewFromInt(6050), VolumeLot: 101833, QueueCount: 1088},
					},
				},
			},
		},
	}

	srv, err := NewServer(Dependencies{
		OrderBook:        store,
		LiveOrderBook:    live,
		OrderBookPollSec: 5,
	})
	if err != nil {
		t.Fatalf("NewServer error: %v", err)
	}
	h := srv.Handler()

	// 1. Live mode during active market registers ticker, sets 5s HTMX trigger, renders metadata & whale wall.
	liveReq := httptest.NewRequest(http.MethodGet, "/partials/orderbook/card?ticker=BBCA&slot=s0&mode=live", nil)
	liveRec := httptest.NewRecorder()
	h.ServeHTTP(liveRec, liveReq)
	if liveRec.Code != http.StatusOK {
		t.Fatalf("GET live card status = %d", liveRec.Code)
	}
	liveBody := liveRec.Body.String()
	if !strings.Contains(liveBody, `hx-trigger="every 5s`) || !strings.Contains(liveBody, "7,275") || !strings.Contains(liveBody, "IEP") || !strings.Contains(liveBody, "bg-amber-500/10") {
		t.Fatalf("expected 5s polling, ARA metadata, IEP row, and whale highlight in live card body")
	}
	if len(live.registered) != 1 || live.registered[0] != "BBCA" {
		t.Fatalf("expected BBCA registered on live poll, got %v", live.registered)
	}

	// 2. Pin in active market saves snapshot and returns badge.
	pinReq := httptest.NewRequest(http.MethodPost, "/partials/orderbook/pin?ticker=BBCA", nil)
	pinRec := httptest.NewRecorder()
	h.ServeHTTP(pinRec, pinReq)
	if pinRec.Code != http.StatusOK || !strings.Contains(pinRec.Body.String(), "Pinned #99") {
		t.Fatalf("unexpected pin response: code=%d body=%s", pinRec.Code, pinRec.Body.String())
	}

	// 3. Synchronized snapshot time-travel queries GetSnapshotAtOrBefore without polling.
	snapReq := httptest.NewRequest(http.MethodGet, "/partials/orderbook/card?ticker=BBCA&slot=s0&mode=snapshot&at=2026-12-01T14:30", nil)
	snapRec := httptest.NewRecorder()
	h.ServeHTTP(snapRec, snapReq)
	if snapRec.Code != http.StatusOK {
		t.Fatalf("GET snapshot card status = %d", snapRec.Code)
	}
	snapBody := snapRec.Body.String()
	if strings.Contains(snapBody, "hx-trigger=") || store.lastOBAtTicker != "BBCA" || store.lastOBAtTime.IsZero() {
		t.Fatalf("expected snapshot mode without polling and GetSnapshotAtOrBefore call; ticker=%q at=%v", store.lastOBAtTicker, store.lastOBAtTime)
	}

	// 4. Card delete unregisters from LiveOrderBook.
	delReq := httptest.NewRequest(http.MethodDelete, "/partials/orderbook/card?ticker=BBCA", nil)
	delRec := httptest.NewRecorder()
	h.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusOK || len(live.unregistered) != 1 || live.unregistered[0] != "BBCA" {
		t.Fatalf("expected BBCA unregistered on DELETE, code=%d unreg=%v", delRec.Code, live.unregistered)
	}

	// 5. Deep-link opens Snapshot mode at snapshot_id.
	dlReq := httptest.NewRequest(http.MethodGet, "/orderbook?ticker=BUMI&snapshot_id=1", nil)
	dlRec := httptest.NewRecorder()
	h.ServeHTTP(dlRec, dlReq)
	if dlRec.Code != http.StatusOK || !strings.Contains(dlRec.Body.String(), `const initialMode = "snapshot"`) {
		t.Fatalf("expected deep-link to initialize snapshot mode cleanly")
	}

	// 6. Closed market strictly blocks live polling even if mode=live requested.
	live.open = false
	live.registered = nil
	closedReq := httptest.NewRequest(http.MethodGet, "/partials/orderbook/card?ticker=BBCA&slot=s0&mode=live", nil)
	closedRec := httptest.NewRecorder()
	h.ServeHTTP(closedRec, closedReq)
	if strings.Contains(closedRec.Body.String(), "hx-trigger=") || len(live.registered) != 0 {
		t.Fatalf("expected closed market to block live registration and polling, registered=%v", live.registered)
	}
}

func TestPolishDefaultsAndCopyCleanups(t *testing.T) {
	store := &fakeWebStore{}
	srv, err := NewServer(Dependencies{
		Broksum:    store,
		DoneDetail: store,
		TradeBook:  &fakeTradeBookWebStore{},
	})
	if err != nil {
		t.Fatalf("NewServer error: %v", err)
	}
	h := srv.Handler()

	// /broksum defaults to BBCA when ticker omitted.
	bsRec := httptest.NewRecorder()
	h.ServeHTTP(bsRec, httptest.NewRequest(http.MethodGet, "/broksum", nil))
	if bsRec.Code != http.StatusOK || !strings.Contains(bsRec.Body.String(), `value="BBCA"`) {
		t.Fatalf("expected /broksum to default to BBCA")
	}

	// /done-details removes redundant/verbose copy and Daily Capture Runner button.
	ddRec := httptest.NewRecorder()
	h.ServeHTTP(ddRec, httptest.NewRequest(http.MethodGet, "/done-details?ticker=BBCA&trade_date=2026-11-18", nil))
	ddBody := ddRec.Body.String()
	for _, banned := range []string{
		"Daily Capture Runner",
		"Open in Broker Summary",
		"Daily aggregated HAKA/HAKI volume",
		"On-demand timestamps &amp; broker counterparties",
		"serialized FIFO queue",
	} {
		if strings.Contains(ddBody, banned) {
			t.Fatalf("expected /done-details not to contain %q", banned)
		}
	}
	if !strings.Contains(ddBody, "Broker Summary &rarr;") {
		t.Fatalf("expected green Broker Summary button on /done-details")
	}
}
