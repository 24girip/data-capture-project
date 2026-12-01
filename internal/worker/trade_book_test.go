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

type fakeTradeBookStore struct {
	mu     sync.Mutex
	saved  []storage.TradeBookResult
	failed map[string]string
}

func newFakeTradeBookStore() *fakeTradeBookStore {
	return &fakeTradeBookStore{failed: make(map[string]string)}
}

func (f *fakeTradeBookStore) SaveBatch(_ context.Context, items []storage.TradeBookResult) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.saved = append(f.saved, items...)
	return nil
}

func (f *fakeTradeBookStore) MarkFailed(_ context.Context, tradeDate time.Time, ticker, _ string, errMsg string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failed[tradeDate.Format("2006-01-02")+"|"+ticker] = errMsg
	return nil
}

func TestTradeBookPoolBatchCooldownZeroAndAuthAbort(t *testing.T) {
	var bbcaCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sym := r.URL.Query().Get("symbol")
		switch sym {
		case "BBCA":
			if bbcaCalls.Add(1) == 1 {
				// First call soft-throttled (blank date)
				_, _ = w.Write([]byte(`{"data":{"book":[],"date":""}}`))
				return
			}
			_, _ = w.Write([]byte(`{"data":{"date":"2026-11-30","previous_price":6000,"book":[{"price":"6,150","buy":{"lot":"100","frequency":"5","value_raw":61500000},"sell":{"lot":"50","frequency":"2","value_raw":30750000},"pre_open":{"lot":"-","frequency":"-","value_raw":0},"post_close":{"lot":"-","frequency":"-","value_raw":0},"total":{"lot":"150","frequency":"7","value_raw":0}}]}}`))
		case "ABBA":
			_, _ = w.Write([]byte(`{"data":{"date":"2026-11-30","previous_price":30,"book":[]}}`))
		default:
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"message":"expired"}`))
		}
	}))
	defer srv.Close()

	cfg := &config.Config{
		TradeBookURL: srv.URL + "/order-trade/trade-book",
		Workers:      2,
		BatchSize:    2,
		MaxRetries:   2,
		HTTPTimeout:  5 * time.Second,
	}
	client := stockbit.NewClient(cfg, nil)
	tokens := &fakeTokenProvider{token: "tok-ok", status: domain.AuthStatusActive}
	store := newFakeTradeBookStore()
	pool := NewTradeBookPool(client, tokens, store, store, fastPacer(), cfg)

	dt := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	stats, err := pool.Run(context.Background(), []domain.CaptureJob{
		{TradeDate: dt, Ticker: "BBCA", DataType: domain.DataTypeTradeBook},
		{TradeDate: dt, Ticker: "ABBA", DataType: domain.DataTypeTradeBook},
	})
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if stats.SucceededJobs != 2 || stats.ZeroTradeJobs != 1 || stats.RowsWritten != 1 || len(store.failed) != 0 {
		t.Fatalf("unexpected stats=%+v failed=%+v", stats, store.failed)
	}

	// Verify 401 aborts cleanly.
	_, err = pool.Run(context.Background(), []domain.CaptureJob{
		{TradeDate: dt, Ticker: "UNVR", DataType: domain.DataTypeTradeBook},
	})
	if !errors.Is(err, domain.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized, got %v", err)
	}
}

func TestTradeBookPoolHalfOpenProbeCoalescingAndRateStepDown(t *testing.T) {
	// Simulate 8 concurrent workers hitting a 1-wave soft throttle window:
	// first 4 requests return blank-date soft throttle, then Stockbit recovers.
	var totalReqs atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := totalReqs.Add(1)
		if n <= 4 {
			_, _ = w.Write([]byte(`{"data":{"book":[],"date":""}}`))
			return
		}
		_, _ = w.Write([]byte(`{"data":{"date":"2026-12-01","previous_price":1000,"book":[{"price":"1,010","buy":{"lot":"50","frequency":"1","value_raw":5050000},"sell":{"lot":"25","frequency":"1","value_raw":2525000},"pre_open":{"lot":"-","frequency":"-","value_raw":0},"post_close":{"lot":"-","frequency":"-","value_raw":0},"total":{"lot":"75","frequency":"2","value_raw":0}}]}}`))
	}))
	defer srv.Close()

	cfg := &config.Config{
		TradeBookURL: srv.URL + "/order-trade/trade-book",
		Workers:      8,
		BatchSize:    4,
		MaxRetries:   2,
		HTTPTimeout:  5 * time.Second,
	}
	pacer := NewPacer(8.5, 0, 0)
	pacer.SetSoftCooldown(5 * time.Millisecond)

	client := stockbit.NewClient(cfg, nil)
	tokens := &fakeTokenProvider{token: "tok-ok", status: domain.AuthStatusActive}
	store := newFakeTradeBookStore()
	pool := NewTradeBookPool(client, tokens, store, store, pacer, cfg)

	dt := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	tickers := []string{"BBCA", "BBRI", "BMRI", "TLKM", "ASII", "BUMI", "ADRO", "ANTM", "INCO", "PTBA", "UNTR", "ICBP"}
	jobs := make([]domain.CaptureJob, 0, len(tickers))
	for _, tkr := range tickers {
		jobs = append(jobs, domain.CaptureJob{TradeDate: dt, Ticker: tkr, DataType: domain.DataTypeTradeBook})
	}

	stats, err := pool.Run(context.Background(), jobs)
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if stats.SucceededJobs != int64(len(tickers)) || stats.FailedJobs != 0 || len(store.failed) != 0 {
		t.Fatalf("expected all %d jobs to recover with 0 failures; stats=%+v failed=%+v", len(tickers), stats, store.failed)
	}
	if gotRPS := pacer.CurrentRPS(); gotRPS != tradeBookSustainedRPS {
		t.Fatalf("expected pacer rate stepped down to %.1f RPS after throttle, got %.1f", tradeBookSustainedRPS, gotRPS)
	}
}

func TestWaitProbeRechecksCooldownAfterLimiterWait(t *testing.T) {
	p := NewPacer(10.0, 0, 0)
	p.SetSoftCooldown(40 * time.Millisecond)

	// Drain initial burst token so the next WaitProbe blocks in limiter.Wait.
	if _, err := p.WaitProbe(context.Background()); err != nil {
		t.Fatalf("initial WaitProbe: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	done := make(chan bool, 1)
	go func() {
		isProbe, err := p.WaitProbe(ctx)
		if err != nil {
			t.Errorf("queued WaitProbe error: %v", err)
			done <- false
			return
		}
		done <- isProbe
	}()

	time.Sleep(15 * time.Millisecond)
	p.TriggerSoftCooldown(time.Now(), 40*time.Millisecond, 40*time.Millisecond)

	select {
	case isProbe := <-done:
		if !isProbe {
			t.Fatalf("expected queued worker to re-check cooldown and become the half-open probe, got isProbe=false")
		}
		p.ReleaseProbe(true)
	case <-ctx.Done():
		t.Fatalf("timed out waiting for WaitProbe: %v", ctx.Err())
	}
}

func TestTradeBookPoolPausesGracefullyOnDegradedQuota(t *testing.T) {
	// Simulate Stockbit 2 req/min degraded tier: 2 OK -> soft-throttle -> 2 OK -> soft-throttle.
	var totalReqs atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := totalReqs.Add(1)
		if n <= 2 || (n >= 4 && n <= 5) {
			_, _ = w.Write([]byte(`{"data":{"date":"2026-12-01","previous_price":1000,"book":[{"price":"1,010","buy":{"lot":"50","frequency":"1","value_raw":5050000},"sell":{"lot":"25","frequency":"1","value_raw":2525000},"pre_open":{"lot":"-","frequency":"-","value_raw":0},"post_close":{"lot":"-","frequency":"-","value_raw":0},"total":{"lot":"75","frequency":"2","value_raw":0}}]}}`))
			return
		}
		_, _ = w.Write([]byte(`{"data":{"book":[],"date":""}}`))
	}))
	defer srv.Close()

	cfg := &config.Config{
		TradeBookURL:         srv.URL + "/order-trade/trade-book",
		Workers:              4,
		BatchSize:            2,
		MaxRetries:           2,
		HTTPTimeout:          5 * time.Second,
		TradeBookWaitOnQuota: false,
	}
	client := stockbit.NewClient(cfg, nil)
	tokens := &fakeTokenProvider{token: "tok-ok", status: domain.AuthStatusActive}
	store := newFakeTradeBookStore()
	pool := NewTradeBookPool(client, tokens, store, store, fastPacer(), cfg)

	dt := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	tickers := []string{"BBCA", "BBRI", "BMRI", "TLKM", "ASII", "BUMI", "ADRO", "ANTM", "INCO", "PTBA", "UNTR", "ICBP"}
	jobs := make([]domain.CaptureJob, 0, len(tickers))
	for _, tkr := range tickers {
		jobs = append(jobs, domain.CaptureJob{TradeDate: dt, Ticker: tkr, DataType: domain.DataTypeTradeBook})
	}

	stats, err := pool.Run(context.Background(), jobs)
	if err != nil {
		t.Fatalf("expected nil error on graceful quota pause, got %v", err)
	}
	if !stats.PausedDueToQuota {
		t.Fatalf("expected PausedDueToQuota=true, stats=%+v", stats)
	}
	if stats.FailedJobs != 0 || len(store.failed) != 0 {
		t.Fatalf("expected 0 failed jobs on quota pause, stats=%+v failed=%+v", stats, store.failed)
	}
	if stats.SucceededJobs < 4 {
		t.Fatalf("expected at least 4 succeeded jobs before pause, got %d", stats.SucceededJobs)
	}
}

func TestTradeBookPoolSwitchesToDripModeWhenWaitEnabled(t *testing.T) {
	// Simulate Stockbit 2 req/min degraded tier: 2 OK -> soft-throttle -> 2 OK -> soft-throttle -> all OK.
	var (
		totalReqs   atomic.Int32
		inFlight    atomic.Int32
		maxInFlight atomic.Int32
		dripReached atomic.Bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := inFlight.Add(1)
		defer inFlight.Add(-1)
		if dripReached.Load() {
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
		}

		n := totalReqs.Add(1)
		if n == 3 || n == 6 {
			_, _ = w.Write([]byte(`{"data":{"book":[],"date":""}}`))
			return
		}
		time.Sleep(5 * time.Millisecond)
		_, _ = w.Write([]byte(`{"data":{"date":"2026-12-01","previous_price":1000,"book":[{"price":"1,010","buy":{"lot":"50","frequency":"1","value_raw":5050000},"sell":{"lot":"25","frequency":"1","value_raw":2525000},"pre_open":{"lot":"-","frequency":"-","value_raw":0},"post_close":{"lot":"-","frequency":"-","value_raw":0},"total":{"lot":"75","frequency":"2","value_raw":0}}]}}`))
	}))
	defer srv.Close()

	cfg := &config.Config{
		TradeBookURL:         srv.URL + "/order-trade/trade-book",
		Workers:              8,
		BatchSize:            4,
		MaxRetries:           2,
		HTTPTimeout:          5 * time.Second,
		TradeBookWaitOnQuota: true,
	}
	client := stockbit.NewClient(cfg, nil)
	tokens := &fakeTokenProvider{token: "tok-ok", status: domain.AuthStatusActive}
	store := newFakeTradeBookStore()
	pool := NewTradeBookPool(client, tokens, store, store, fastPacer(), cfg)
	pool.SetEventHandler(func(ev WorkerEvent) {
		if ev.Kind == "drip_mode" {
			dripReached.Store(true)
		}
	})

	dt := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	tickers := []string{"BBCA", "BBRI", "BMRI", "TLKM", "ASII", "BUMI", "ADRO", "ANTM"}
	jobs := make([]domain.CaptureJob, 0, len(tickers))
	for _, tkr := range tickers {
		jobs = append(jobs, domain.CaptureJob{TradeDate: dt, Ticker: tkr, DataType: domain.DataTypeTradeBook})
	}

	stats, err := pool.Run(context.Background(), jobs)
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if stats.PausedDueToQuota {
		t.Fatalf("expected PausedDueToQuota=false in drip mode, stats=%+v", stats)
	}
	if stats.SucceededJobs != int64(len(tickers)) || stats.FailedJobs != 0 {
		t.Fatalf("expected all %d jobs to succeed in drip mode, stats=%+v", len(tickers), stats)
	}
	if maxInFlight.Load() > 1 {
		t.Fatalf("expected max concurrency <= 1 in drip mode, got %d", maxInFlight.Load())
	}
}
