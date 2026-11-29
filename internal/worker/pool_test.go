package worker

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"stockbit-capture/internal/adapter/stockbit"
	"stockbit-capture/internal/config"
	"stockbit-capture/internal/domain"
	"stockbit-capture/internal/planner"
	"stockbit-capture/internal/storage"
)

type fakeTokenProvider struct {
	mu          sync.Mutex
	token       string
	status      string
	refreshErr  error
	refreshNext string
}

func (f *fakeTokenProvider) GetToken(_ context.Context) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.status == domain.AuthStatusExpired || f.token == "" {
		return "", domain.ErrUnauthorized
	}
	return f.token, nil
}

func (f *fakeTokenProvider) SetToken(_ context.Context, accessToken, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.token = accessToken
	f.status = domain.AuthStatusActive
	return nil
}

func (f *fakeTokenProvider) MarkExpired(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.status = domain.AuthStatusExpired
	return nil
}

func (f *fakeTokenProvider) TryRefresh(_ context.Context) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.refreshErr != nil || f.refreshNext == "" {
		f.status = domain.AuthStatusExpired
		return "", domain.ErrUnauthorized
	}
	f.token = f.refreshNext
	f.status = domain.AuthStatusActive
	return f.token, nil
}

func (f *fakeTokenProvider) Status(_ context.Context) (*domain.TokenStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return &domain.TokenStatus{
		Provider: "stockbit",
		Status:   f.status,
	}, nil
}

type fakeBroksumStore struct {
	mu           sync.Mutex
	batches      [][]storage.BroksumResult
	rows         []domain.BrokerSummary
	doneKeys     map[string]struct{}
	failed       map[string]string
	pendingCount int
}

func newFakeBroksumStore() *fakeBroksumStore {
	return &fakeBroksumStore{
		doneKeys: make(map[string]struct{}),
		failed:   make(map[string]string),
	}
}

func (s *fakeBroksumStore) SaveBatch(_ context.Context, items []storage.BroksumResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := append([]storage.BroksumResult(nil), items...)
	s.batches = append(s.batches, cp)
	for _, it := range items {
		s.rows = append(s.rows, it.Rows...)
		s.doneKeys[planner.CheckpointKey(it.Job.TradeDate, it.Job.Ticker)] = struct{}{}
	}
	return nil
}

func (s *fakeBroksumStore) MarkFailed(_ context.Context, tradeDate time.Time, ticker, _ string, errMsg string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failed[planner.CheckpointKey(tradeDate, ticker)] = errMsg
	return nil
}

func (s *fakeBroksumStore) GetDoneKeys(_ context.Context, _ string, _, _ time.Time, _ bool) (map[string]struct{}, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]struct{}, len(s.doneKeys))
	for k := range s.doneKeys {
		out[k] = struct{}{}
	}
	return out, nil
}

func (s *fakeBroksumStore) UpsertPendingBatch(_ context.Context, jobs []domain.CaptureJob) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pendingCount += len(jobs)
	return nil
}

func (s *fakeBroksumStore) ListFailed(_ context.Context, _ string, _ *time.Time) ([]domain.CaptureJob, error) {
	return nil, nil
}

func fastPacer() *Pacer {
	p := NewPacer(0, 0, 0)
	p.baseBackoff = 5 * time.Millisecond
	p.maxBackoff = 20 * time.Millisecond
	p.SetSoftCooldown(5 * time.Millisecond)
	return p
}

func sampleBroksumJSON(ticker, dateStr string) string {
	return fmt.Sprintf(`{
		"message":"ok",
		"data":{
			"from":%q,
			"to":%q,
			"broker_summary":{
				"symbol":%q,
				"brokers_buy":[{"blot":"100","blotv":"10000","bval":"1000000","bvalv":"1000000","netbs_broker_code":"AK","netbs_buy_avg_price":"100","netbs_date":%q,"netbs_stock_code":%q,"type":"Asing","freq":"5"}],
				"brokers_sell":[]
			}
		}
	}`, dateStr, dateStr, ticker, dateStr[:4]+dateStr[5:7]+dateStr[8:10], ticker)
}

func TestBroksumPoolLimit100BatchAndSkipDoneReplan(t *testing.T) {
	var seenLimits sync.Map
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenLimits.Store(r.URL.Path, r.URL.Query().Get("limit"))
		if r.Header.Get("Authorization") != "Bearer tok-1" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		ticker := r.URL.Path[len("/marketdetectors/"):]
		if ticker == "EMPTY" {
			_, _ = w.Write([]byte(`{"data":{"from":"2026-11-23","broker_summary":{"symbol":"EMPTY","brokers_buy":[],"brokers_sell":[]}}}`))
			return
		}
		_, _ = w.Write([]byte(sampleBroksumJSON(ticker, "2026-11-23")))
	}))
	defer srv.Close()

	cfg := &config.Config{
		BroksumBaseURL:      srv.URL + "/marketdetectors",
		BroksumLimit:        100,
		BroksumTxType:       "TRANSACTION_TYPE_NET",
		BroksumMarketBoard:  "MARKET_BOARD_REGULER",
		BroksumInvestorType: "INVESTOR_TYPE_ALL",
		Workers:             3,
		BatchSize:           2,
		MaxRetries:          2,
		HTTPTimeout:         5 * time.Second,
	}

	client := stockbit.NewClient(cfg, nil)
	tokens := &fakeTokenProvider{token: "tok-1", status: domain.AuthStatusActive}
	store := newFakeBroksumStore()
	pool := NewBroksumPool(client, tokens, store, store, fastPacer(), cfg)

	tradeDate := time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC)
	jobs := []domain.CaptureJob{
		{TradeDate: tradeDate, Ticker: "BUMI", DataType: domain.DataTypeBroksum},
		{TradeDate: tradeDate, Ticker: "BBCA", DataType: domain.DataTypeBroksum},
		{TradeDate: tradeDate, Ticker: "EMPTY", DataType: domain.DataTypeBroksum},
	}

	stats, err := pool.Run(context.Background(), jobs)
	if err != nil {
		t.Fatalf("pool.Run error: %v", err)
	}
	if stats.SucceededJobs != 3 || stats.ZeroTradeJobs != 1 || stats.RowsWritten != 2 {
		t.Fatalf("unexpected stats: %+v", stats)
	}

	for _, p := range []string{"/marketdetectors/BUMI", "/marketdetectors/BBCA", "/marketdetectors/EMPTY"} {
		v, ok := seenLimits.Load(p)
		if !ok || v != "100" {
			t.Fatalf("limit for %s = %v (ok=%v), want 100", p, v, ok)
		}
	}

	// Verify re-running planner skips all DONE entries.
	p := planner.New(&staticTickers{list: []domain.Ticker{
		{Ticker: "BUMI", IsActive: true},
		{Ticker: "BBCA", IsActive: true},
		{Ticker: "EMPTY", IsActive: true},
	}}, store, nil)
	replanJobs, err := p.PlanBroksumBackfill(context.Background(), tradeDate, tradeDate)
	if err != nil {
		t.Fatal(err)
	}
	if len(replanJobs) != 0 {
		t.Fatalf("replan expected 0 jobs after DONE, got %d", len(replanJobs))
	}
}

func TestBroksumPool429RetriesAndExhaustion(t *testing.T) {
	var bumiCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/marketdetectors/BUMI":
			if bumiCalls.Add(1) <= 2 {
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte("slow down"))
				return
			}
			_, _ = w.Write([]byte(sampleBroksumJSON("BUMI", "2026-11-23")))
		case "/marketdetectors/FAIL":
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte("always throttled"))
		}
	}))
	defer srv.Close()

	cfg := &config.Config{
		BroksumBaseURL: srv.URL + "/marketdetectors",
		BroksumLimit:   100,
		Workers:        2,
		BatchSize:      2,
		MaxRetries:     2,
		HTTPTimeout:    5 * time.Second,
	}
	client := stockbit.NewClient(cfg, nil)
	tokens := &fakeTokenProvider{token: "tok-1", status: domain.AuthStatusActive}
	store := newFakeBroksumStore()
	pool := NewBroksumPool(client, tokens, store, store, fastPacer(), cfg)

	tradeDate := time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC)
	jobs := []domain.CaptureJob{
		{TradeDate: tradeDate, Ticker: "BUMI", DataType: domain.DataTypeBroksum},
		{TradeDate: tradeDate, Ticker: "FAIL", DataType: domain.DataTypeBroksum},
	}

	stats, err := pool.Run(context.Background(), jobs)
	if err != nil {
		t.Fatalf("pool.Run error: %v", err)
	}
	if stats.SucceededJobs != 1 || stats.FailedJobs != 1 {
		t.Fatalf("stats = %+v, want 1 succeeded and 1 failed", stats)
	}
	if _, ok := store.failed["2026-11-23|FAIL"]; !ok {
		t.Fatalf("expected FAIL to be marked FAILED in capture_logs")
	}
}

func TestBroksumPool401ImmediateGracefulHaltAndTokenExpired(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/marketdetectors/OK" {
			_, _ = w.Write([]byte(sampleBroksumJSON("OK", "2026-11-23")))
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"message":"token expired"}`))
	}))
	defer srv.Close()

	cfg := &config.Config{
		BroksumBaseURL: srv.URL + "/marketdetectors",
		BroksumLimit:   100,
		Workers:        1, // deterministic sequential order: OK succeeds, UNAUTH aborts before NEXT
		BatchSize:      10,
		MaxRetries:     3,
		HTTPTimeout:    5 * time.Second,
	}
	client := stockbit.NewClient(cfg, nil)
	tokens := &fakeTokenProvider{token: "tok-expired", status: domain.AuthStatusActive}
	store := newFakeBroksumStore()
	pool := NewBroksumPool(client, tokens, store, store, fastPacer(), cfg)

	tradeDate := time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC)
	jobs := []domain.CaptureJob{
		{TradeDate: tradeDate, Ticker: "OK", DataType: domain.DataTypeBroksum},
		{TradeDate: tradeDate, Ticker: "UNAUTH", DataType: domain.DataTypeBroksum},
		{TradeDate: tradeDate, Ticker: "NEXT", DataType: domain.DataTypeBroksum},
	}

	stats, err := pool.Run(context.Background(), jobs)
	if !errors.Is(err, domain.ErrUnauthorized) {
		t.Fatalf("pool.Run err = %v, want ErrUnauthorized", err)
	}
	if !stats.AbortedDueToAuth || stats.SucceededJobs != 1 || stats.FailedJobs != 0 {
		t.Fatalf("unexpected stats on 401 abort: %+v", stats)
	}
	if len(store.failed) != 0 {
		t.Fatalf("expected 0 FAILED rows on 401 abort (should remain PENDING), got %+v", store.failed)
	}
	st, _ := tokens.Status(context.Background())
	if st.Status != domain.AuthStatusExpired {
		t.Fatalf("token status = %s, want EXPIRED", st.Status)
	}
}

type staticTickers struct {
	list []domain.Ticker
}

func (s *staticTickers) ListActive(_ context.Context) ([]domain.Ticker, error) {
	return s.list, nil
}

type fakeOrderBookStore struct {
	mu        sync.Mutex
	snapshots []*domain.OrderBookSnapshot
}

func (s *fakeOrderBookStore) SaveSnapshot(_ context.Context, snap *domain.OrderBookSnapshot, _ int) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := int64(len(s.snapshots) + 1)
	snap.ID = id
	s.snapshots = append(s.snapshots, snap)
	return id, nil
}

func TestOrderBookRunnerMockAndMarketHours(t *testing.T) {
	mock := stockbit.NewMockOrderBookProvider()
	store := &fakeOrderBookStore{}
	runner := NewOrderBookRunner(mock, nil, store, nil, fastPacer(), &config.Config{Workers: 2, MaxRetries: 1})

	// Saturday 10:00 WIB -> closed unless IgnoreMarketHours is true.
	wib := time.FixedZone("WIB", 7*3600)
	runner.nowFn = func() time.Time {
		return time.Date(2026, 11, 28, 10, 0, 0, 0, wib)
	}

	closedStats, err := runner.Run(context.Background(), OrderBookOptions{
		Tickers:           []string{"BUMI", "BMRI", "BBCA"},
		IgnoreMarketHours: false,
		Mock:              true,
	})
	if err != nil {
		t.Fatalf("closed Run error: %v", err)
	}
	if closedStats.SkippedClosed != 1 || closedStats.SnapshotsSaved != 0 {
		t.Fatalf("expected skipped outside market hours, got %+v", closedStats)
	}

	stats, err := runner.Run(context.Background(), OrderBookOptions{
		Tickers:           []string{"BUMI", "BMRI", "BBCA"},
		IgnoreMarketHours: true,
		Mock:              true,
	})
	if err != nil {
		t.Fatalf("mock Run error: %v", err)
	}
	if stats.SnapshotsSaved != 3 || len(store.snapshots) != 3 {
		t.Fatalf("SnapshotsSaved = %d (stored %d), want 3", stats.SnapshotsSaved, len(store.snapshots))
	}
	for _, snap := range store.snapshots {
		if len(snap.Levels) != 20 {
			t.Fatalf("%s level count = %d, want 20 (10 BID + 10 ASK)", snap.Ticker, len(snap.Levels))
		}
	}
}

func TestBroksumPoolSoftThrottledPayloadRetriesAndFailsOnExhaustion(t *testing.T) {
	var recoverCalls atomic.Int32
	throttledBody := []byte(`{"message":"Successfully retrieved market detector data","data":{"broker_summary":{"brokers_buy":[],"brokers_sell":[],"symbol":""},"from":"","to":""}}`)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/marketdetectors/RECOVER":
			if recoverCalls.Add(1) <= 2 {
				_, _ = w.Write(throttledBody)
				return
			}
			_, _ = w.Write([]byte(sampleBroksumJSON("RECOVER", "2026-11-18")))
		case "/marketdetectors/STUCK":
			_, _ = w.Write(throttledBody)
		}
	}))
	defer srv.Close()

	cfg := &config.Config{
		BroksumBaseURL: srv.URL + "/marketdetectors",
		BroksumLimit:   100,
		Workers:        2,
		BatchSize:      2,
		MaxRetries:     2,
		HTTPTimeout:    5 * time.Second,
	}
	client := stockbit.NewClient(cfg, nil)
	tokens := &fakeTokenProvider{token: "tok-1", status: domain.AuthStatusActive}
	store := newFakeBroksumStore()
	pool := NewBroksumPool(client, tokens, store, store, fastPacer(), cfg)

	tradeDate := time.Date(2026, 11, 18, 0, 0, 0, 0, time.UTC)
	jobs := []domain.CaptureJob{
		{TradeDate: tradeDate, Ticker: "RECOVER", DataType: domain.DataTypeBroksum},
		{TradeDate: tradeDate, Ticker: "STUCK", DataType: domain.DataTypeBroksum},
	}

	stats, err := pool.Run(context.Background(), jobs)
	if err != nil {
		t.Fatalf("pool.Run error: %v", err)
	}
	if stats.SucceededJobs != 1 || stats.ZeroTradeJobs != 0 || stats.FailedJobs != 1 {
		t.Fatalf("stats = %+v, want SucceededJobs=1 ZeroTradeJobs=0 FailedJobs=1", stats)
	}
	if _, ok := store.failed["2026-11-18|STUCK"]; !ok {
		t.Fatalf("expected STUCK to be marked FAILED, never DONE(0 rows)")
	}
	if _, ok := store.doneKeys["2026-11-18|STUCK"]; ok {
		t.Fatalf("STUCK must not be recorded in doneKeys")
	}
}

func TestBroksumPoolEmitsWorkerEvents(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ticker := r.URL.Path[len("/marketdetectors/"):]
		if ticker == "EMPTY" {
			_, _ = w.Write([]byte(`{"data":{"from":"2026-11-18","to":"2026-11-18","broker_summary":{"symbol":"EMPTY","brokers_buy":[],"brokers_sell":[]}}}`))
			return
		}
		_, _ = w.Write([]byte(sampleBroksumJSON(ticker, "2026-11-18")))
	}))
	defer srv.Close()

	cfg := &config.Config{
		BroksumBaseURL: srv.URL + "/marketdetectors",
		BroksumLimit:   100,
		Workers:        2,
		BatchSize:      2,
		MaxRetries:     1,
		HTTPTimeout:    5 * time.Second,
	}
	client := stockbit.NewClient(cfg, nil)
	tokens := &fakeTokenProvider{token: "tok-1", status: domain.AuthStatusActive}
	store := newFakeBroksumStore()
	pool := NewBroksumPool(client, tokens, store, store, fastPacer(), cfg)

	var mu sync.Mutex
	var events []WorkerEvent
	pool.SetEventHandler(func(ev WorkerEvent) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	})

	tradeDate := time.Date(2026, 11, 18, 0, 0, 0, 0, time.UTC)
	_, err := pool.Run(context.Background(), []domain.CaptureJob{
		{TradeDate: tradeDate, Ticker: "BBCA", DataType: domain.DataTypeBroksum},
		{TradeDate: tradeDate, Ticker: "EMPTY", DataType: domain.DataTypeBroksum},
	})
	if err != nil {
		t.Fatalf("pool.Run error: %v", err)
	}

	var sawDone, sawZero, sawBatch bool
	for _, ev := range events {
		if ev.Kind == "done" && ev.WorkerID >= 1 {
			sawDone = true
		}
		if ev.Kind == "zero" && ev.WorkerID >= 1 {
			sawZero = true
		}
		if ev.Kind == "batch_flush" && ev.WorkerID == 0 {
			sawBatch = true
		}
	}
	if !sawDone || !sawZero || !sawBatch {
		t.Fatalf("missing expected events: done=%v zero=%v batch=%v", sawDone, sawZero, sawBatch)
	}
}

type fakeBrokerBackfillStore struct {
	mu       sync.Mutex
	rows     []domain.BrokerSummary
	doneLogs map[string]int
}

func (s *fakeBrokerBackfillStore) SaveRows(_ context.Context, rows []domain.BrokerSummary) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows = append(s.rows, rows...)
	return nil
}

func (s *fakeBrokerBackfillStore) MarkDoneBatch(_ context.Context, tradeDate time.Time, _ string, counts map[string]int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.doneLogs == nil {
		s.doneLogs = make(map[string]int)
	}
	for tkr, cnt := range counts {
		s.doneLogs[planner.CheckpointKey(tradeDate, tkr)] = cnt
	}
	return nil
}

func TestBrokerBackfillPoolSavesFilteredRowsAndMarksDayDone(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/findata-view/marketdetectors/brokers":
			_, _ = w.Write([]byte(`{"data":[{"code":"AK"},{"code":"YP"}]}`))
		case "/findata-view/marketdetectors/activity/AK/detail":
			_, _ = w.Write([]byte(`{
				"data":{
					"from":"2026-11-18","to":"2026-11-18",
					"broker_summary":{
						"brokers_buy":[
							{"netbs_broker_code":"AK","netbs_stock_code":"BBCA","netbs_date":"20261118","blot":"100","bval":"1000000","netbs_buy_avg_price":"5000","type":"Asing"},
							{"netbs_broker_code":"AK","netbs_stock_code":"BUMI-W","netbs_date":"20261118","blot":"50","bval":"50000","netbs_buy_avg_price":"10","type":"Asing"}
						],
						"brokers_sell":[]
					}
				}
			}`))
		case "/findata-view/marketdetectors/activity/YP/detail":
			_, _ = w.Write([]byte(`{
				"data":{
					"from":"2026-11-18","to":"2026-11-18",
					"broker_summary":{
						"brokers_buy":[],
						"brokers_sell":[
							{"netbs_broker_code":"YP","netbs_stock_code":"BUMI","netbs_date":"20261118","slot":"-200","sval":"-2000000","netbs_sell_avg_price":"130","type":"Lokal"}
						]
					}
				}
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cfg := &config.Config{
		BrokerListURL:         srv.URL + "/findata-view/marketdetectors/brokers",
		BrokerActivityBaseURL: srv.URL + "/findata-view/marketdetectors/activity",
		Workers:               2,
		MaxRetries:            1,
		HTTPTimeout:           5 * time.Second,
	}
	client := stockbit.NewClient(cfg, nil)
	tokens := &fakeTokenProvider{token: "tok-1", status: domain.AuthStatusActive}
	store := &fakeBrokerBackfillStore{}
	pool := NewBrokerBackfillPool(client, tokens, store, fastPacer(), cfg)

	d := time.Date(2026, 11, 18, 0, 0, 0, 0, time.UTC)
	days := []planner.BrokerDayPlan{{TradeDate: d, Tickers: []string{"BBCA", "BUMI", "ABBA"}}}
	known := map[string]struct{}{"BBCA": {}, "BUMI": {}, "ABBA": {}}

	stats, err := pool.Run(context.Background(), days, known, nil)
	if err != nil {
		t.Fatalf("BrokerBackfillPool.Run error: %v", err)
	}
	if stats.CompletedDays != 1 || stats.SucceededBrokers != 2 || stats.RowsWritten != 2 || stats.SkippedUnknownTickers != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if store.doneLogs["2026-11-18|BBCA"] != 1 || store.doneLogs["2026-11-18|BUMI"] != 1 || store.doneLogs["2026-11-18|ABBA"] != 0 {
		t.Fatalf("unexpected doneLogs: %+v", store.doneLogs)
	}
}
