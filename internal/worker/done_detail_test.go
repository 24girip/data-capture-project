package worker

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"stockbit-capture/internal/adapter/stockbit"
	"stockbit-capture/internal/config"
	"stockbit-capture/internal/domain"
	"stockbit-capture/internal/storage"
)

type fakeDoneDetailStore struct {
	mu       sync.Mutex
	rows     []domain.DoneDetail
	seen     map[string]struct{}
	failed   map[string]string
	doneLogs map[string]int
}

func newFakeDoneDetailStore() *fakeDoneDetailStore {
	return &fakeDoneDetailStore{
		seen:     make(map[string]struct{}),
		failed:   make(map[string]string),
		doneLogs: make(map[string]int),
	}
}

func (s *fakeDoneDetailStore) appendDedupLocked(rows []domain.DoneDetail) {
	for _, r := range rows {
		key := r.TradeDate.Format("2006-01-02") + "|" + r.Ticker + "|" + r.TradeNumber
		if _, ok := s.seen[key]; ok {
			continue
		}
		s.seen[key] = struct{}{}
		s.rows = append(s.rows, r)
	}
}

func (s *fakeDoneDetailStore) UpsertTrades(_ context.Context, rows []domain.DoneDetail) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.appendDedupLocked(rows)
	return nil
}

func (s *fakeDoneDetailStore) SaveBatch(_ context.Context, items []storage.DoneDetailResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, it := range items {
		s.appendDedupLocked(it.Rows)
		s.doneLogs[it.TradeDate.Format("2006-01-02")+"|"+it.Ticker] = len(s.rows)
	}
	return nil
}

func (s *fakeDoneDetailStore) MarkFailed(_ context.Context, tradeDate time.Time, ticker, _ string, errMsg string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failed[tradeDate.Format("2006-01-02")+"|"+ticker] = errMsg
	return nil
}

func TestDoneDetailRunnerFullDayPaginationAndRetry(t *testing.T) {
	var bbcaCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("symbols") != "BBCA" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		cursor := r.URL.Query().Get("trade_number")
		if cursor == "" {
			if bbcaCalls.Add(1) == 1 {
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte("slow down"))
				return
			}
			_, _ = w.Write([]byte(`{"data":{"date":"2026-11-27","running_trade":[
				{"trade_number":"100","time":"15:59:50","code":"BBCA","price":"5,800","lot":"100","action":"buy","buyer":"AK [F]","seller":"YP [D]"},
				{"trade_number":"99","time":"15:59:45","code":"BBCA","price":"5,775","lot":"50","action":"sell","buyer":"PD","seller":"ZP"}
			]}}`))
			return
		}
		switch cursor {
		case "99":
			// Include boundary row "99" plus new row "98" (equals pageLimit=2, so runner checks next page).
			_, _ = w.Write([]byte(`{"data":{"date":"2026-11-27","running_trade":[
				{"trade_number":"99","time":"15:59:45","code":"BBCA","price":"5,775","lot":"50","action":"sell","buyer":"PD","seller":"ZP"},
				{"trade_number":"98","time":"15:59:40","code":"BBCA","price":"5,775","lot":"25","action":"buy","buyer":"BK","seller":"NI"}
			]}}`))
		case "98":
			// Final empty page ends full-day pagination cleanly.
			_, _ = w.Write([]byte(`{"data":{"date":"2026-11-27","running_trade":[]}}`))
		default:
			t.Fatalf("unexpected cursor %q", cursor)
		}
	}))
	defer srv.Close()

	cfg := &config.Config{
		DoneDetailURL:     srv.URL + "/order-trade/running-trade",
		DoneDetailLimit:   2,
		DoneDetailSort:    "DESC",
		DoneDetailOrderBy: "RUNNING_TRADE_ORDER_BY_TIME",
		Workers:           2,
		MaxRetries:        2,
		HTTPTimeout:       5 * time.Second,
	}
	client := stockbit.NewClient(cfg, nil)
	tokens := &fakeTokenProvider{token: "tok-ok", status: domain.AuthStatusActive}
	store := newFakeDoneDetailStore()
	runner := NewDoneDetailRunner(client, tokens, store, store, fastPacer(), cfg)

	dt := time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC)
	stats, err := runner.Run(context.Background(), DoneDetailOptions{
		Tickers:   []string{"BBCA"},
		TradeDate: &dt,
	})
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if stats.Succeeded != 1 || stats.RowsWritten != 3 || stats.PagesFetched != 3 || len(store.rows) != 3 {
		t.Fatalf("unexpected stats/rows: stats=%+v len=%d", stats, len(store.rows))
	}
}

func TestDoneDetailRunner401FlushAndMockFullDay(t *testing.T) {
	var pageCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if pageCalls.Add(1) == 1 && r.URL.Query().Get("symbols") == "BBCA" {
			_, _ = w.Write([]byte(`{"data":{"date":"2026-11-27","running_trade":[
				{"trade_number":"100","time":"15:59:50","code":"BBCA","price":"5,800","lot":"100","action":"buy"},
				{"trade_number":"99","time":"15:59:45","code":"BBCA","price":"5,775","lot":"50","action":"sell"}
			]}}`))
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"message":"expired"}`))
	}))
	defer srv.Close()

	cfg := &config.Config{
		DoneDetailURL:   srv.URL + "/order-trade/running-trade",
		DoneDetailLimit: 2,
		Workers:         1,
		MaxRetries:      2,
		HTTPTimeout:     5 * time.Second,
	}
	client := stockbit.NewClient(cfg, nil)
	tokens := &fakeTokenProvider{token: "tok-bad", status: domain.AuthStatusActive}
	store := newFakeDoneDetailStore()
	runner := NewDoneDetailRunner(client, tokens, store, store, fastPacer(), cfg)

	stats, err := runner.Run(context.Background(), DoneDetailOptions{
		Tickers: []string{"BBCA", "BUMI"},
	})
	if !errors.Is(err, domain.ErrUnauthorized) || !stats.AbortedDueToAuth {
		t.Fatalf("expected ErrUnauthorized abort, got (%+v, %v)", stats, err)
	}
	if len(store.rows) != 2 {
		t.Fatalf("expected 2 page-1 rows flushed on 401 abort, got %d", len(store.rows))
	}
	if len(store.doneLogs) != 0 || len(store.failed) != 0 {
		t.Fatalf("expected 0 DONE/FAILED logs on 401 abort, got done=%+v failed=%+v", store.doneLogs, store.failed)
	}

	// Verify mock mode fetches all 200 trades per ticker across 3 pages automatically.
	mockStore := newFakeDoneDetailStore()
	mockCfg := &config.Config{DoneDetailLimit: 80, Workers: 2, MaxRetries: 1}
	mockRunner := NewDoneDetailRunner(stockbit.NewMockDoneDetailProvider(), nil, mockStore, mockStore, fastPacer(), mockCfg)
	dt := time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC)
	mStats, mErr := mockRunner.Run(context.Background(), DoneDetailOptions{
		Tickers:   []string{"BBCA", "BUMI"},
		TradeDate: &dt,
		Mock:      true,
	})
	if mErr != nil {
		t.Fatalf("mock Run error: %v", mErr)
	}
	if mStats.Succeeded != 2 || mStats.PagesFetched != 6 || mStats.RowsWritten != 400 || len(mockStore.rows) != 400 {
		t.Fatalf("unexpected full-day mock stats: %+v stored=%d", mStats, len(mockStore.rows))
	}
}

func TestDoneDetailRunnerSoftThrottleRecoveryAndUnavailableDate(t *testing.T) {
	t.Run("recovers from blank-date soft throttle on page 2", func(t *testing.T) {
		var p2Calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			cursor := r.URL.Query().Get("trade_number")
			if cursor == "" {
				_, _ = w.Write([]byte(`{"data":{"date":"2026-11-30","is_open_market":false,"is_show_bs":true,"running_trade":[
					{"trade_number":"200","time":"15:59:50","code":"BBCA","price":"5,950","lot":"100","action":"buy"},
					{"trade_number":"199","time":"15:59:45","code":"BBCA","price":"5,950","lot":"50","action":"sell"}
				]}}`))
				return
			}
			if p2Calls.Add(1) == 1 {
				_, _ = w.Write([]byte(`{"message":"Successfully loaded running trade data","data":{"is_open_market":false,"running_trade":[],"is_show_bs":false,"break_time_left_seconds":0,"date":""}}`))
				return
			}
			_, _ = w.Write([]byte(`{"data":{"date":"2026-11-30","is_open_market":false,"is_show_bs":true,"running_trade":[
				{"trade_number":"198","time":"15:59:40","code":"BBCA","price":"5,925","lot":"25","action":"buy"}
			]}}`))
		}))
		defer srv.Close()

		cfg := &config.Config{
			DoneDetailURL:   srv.URL + "/order-trade/running-trade",
			DoneDetailLimit: 2,
			Workers:         1,
			MaxRetries:      2,
			HTTPTimeout:     5 * time.Second,
		}
		client := stockbit.NewClient(cfg, nil)
		tokens := &fakeTokenProvider{token: "tok-ok", status: domain.AuthStatusActive}
		store := newFakeDoneDetailStore()
		runner := NewDoneDetailRunner(client, tokens, store, store, fastPacer(), cfg)

		dt := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
		stats, err := runner.Run(context.Background(), DoneDetailOptions{
			Tickers:   []string{"BBCA"},
			TradeDate: &dt,
		})
		if err != nil {
			t.Fatalf("Run error: %v", err)
		}
		if stats.Succeeded != 1 || stats.RowsWritten != 3 || len(store.rows) != 3 || len(store.failed) != 0 {
			t.Fatalf("unexpected recovery stats=%+v rows=%d failed=%+v", stats, len(store.rows), store.failed)
		}
	})

	t.Run("marks failed when retries exhaust on blank-date payload", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"message":"Successfully loaded running trade data","data":{"is_open_market":false,"running_trade":[],"is_show_bs":false,"break_time_left_seconds":0,"date":""}}`))
		}))
		defer srv.Close()

		cfg := &config.Config{
			DoneDetailURL:   srv.URL + "/order-trade/running-trade",
			DoneDetailLimit: 2,
			Workers:         1,
			MaxRetries:      1,
			HTTPTimeout:     5 * time.Second,
		}
		client := stockbit.NewClient(cfg, nil)
		tokens := &fakeTokenProvider{token: "tok-ok", status: domain.AuthStatusActive}
		store := newFakeDoneDetailStore()
		runner := NewDoneDetailRunner(client, tokens, store, store, fastPacer(), cfg)

		dt := time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC)
		stats, err := runner.Run(context.Background(), DoneDetailOptions{
			Tickers:   []string{"BBCA"},
			TradeDate: &dt,
		})
		if err != nil {
			t.Fatalf("Run error: %v", err)
		}
		if stats.Failed != 1 || stats.Succeeded != 0 || stats.ZeroTrade != 0 || len(store.doneLogs) != 0 || len(store.failed) != 1 {
			t.Fatalf("expected 1 failed and 0 done logs, got stats=%+v done=%+v failed=%+v", stats, store.doneLogs, store.failed)
		}
	})
}

func TestDoneDetailRunnerResumablePagination(t *testing.T) {
	var seenCursors []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cursor := r.URL.Query().Get("trade_number")
		seenCursors = append(seenCursors, cursor)
		switch cursor {
		case "150":
			_, _ = w.Write([]byte(`{"data":{"date":"2026-11-30","is_show_bs":true,"running_trade":[
				{"trade_number":"149","time":"10:00:00","code":"BBCA","price":"6,000","lot":"10","action":"buy"}
			]}}`))
		case "":
			// Intraday catch-up page reaching down to maxTN=180
			_, _ = w.Write([]byte(`{"data":{"date":"2026-12-01","is_show_bs":true,"running_trade":[
				{"trade_number":"190","time":"14:00:00","code":"BBCA","price":"6,025","lot":"20","action":"buy"},
				{"trade_number":"180","time":"13:30:00","code":"BBCA","price":"6,000","lot":"15","action":"sell"}
			]}}`))
		default:
			_, _ = w.Write([]byte(`{"data":{"date":"2026-11-30","is_show_bs":true,"running_trade":[]}}`))
		}
	}))
	defer srv.Close()

	cfg := &config.Config{
		DoneDetailURL:   srv.URL + "/order-trade/running-trade",
		DoneDetailLimit: 2,
		Workers:         1,
		MaxRetries:      1,
		HTTPTimeout:     5 * time.Second,
	}
	client := stockbit.NewClient(cfg, nil)
	tokens := &fakeTokenProvider{token: "tok-ok", status: domain.AuthStatusActive}

	// Closed day resume jumps directly to ResumeMinTN="150".
	storeClosed := newFakeDoneDetailStore()
	runner := NewDoneDetailRunner(client, tokens, storeClosed, storeClosed, fastPacer(), cfg)
	closedDt := time.Now().UTC().AddDate(0, 0, -2)
	_, err := runner.Run(context.Background(), DoneDetailOptions{
		Tickers:     []string{"BBCA"},
		TradeDate:   &closedDt,
		ResumeMinTN: "150",
	})
	if err != nil {
		t.Fatalf("closed resume Run error: %v", err)
	}
	if len(seenCursors) != 1 || seenCursors[0] != "150" || len(storeClosed.rows) != 1 {
		t.Fatalf("expected direct resume at cursor=150, got cursors=%v rows=%d", seenCursors, len(storeClosed.rows))
	}

	// Intraday catch-up scans from "" down to ResumeMaxTN="180", then jumps to ResumeMinTN="150".
	seenCursors = nil
	storeLive := newFakeDoneDetailStore()
	runnerLive := NewDoneDetailRunner(client, tokens, storeLive, storeLive, fastPacer(), cfg)
	nowWIB := time.Now().In(runnerLive.wibLoc)
	todayDt := time.Date(nowWIB.Year(), nowWIB.Month(), nowWIB.Day(), 0, 0, 0, 0, time.UTC)
	_, err = runnerLive.Run(context.Background(), DoneDetailOptions{
		Tickers:     []string{"BBCA"},
		TradeDate:   &todayDt,
		ResumeMaxTN: "180",
		ResumeMinTN: "150",
	})
	if err != nil {
		t.Fatalf("intraday resume Run error: %v", err)
	}
	if len(seenCursors) != 2 || seenCursors[0] != "" || seenCursors[1] != "150" || len(storeLive.rows) != 3 {
		t.Fatalf("expected cursors [\"\", \"150\"] with 3 rows, got cursors=%v rows=%d", seenCursors, len(storeLive.rows))
	}
}
