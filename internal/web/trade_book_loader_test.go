package web

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"stockbit-capture/internal/domain"
	"stockbit-capture/internal/storage"
)

type stubTradeBookFetcher struct {
	calls     atomic.Int32
	gate      chan struct{}
	failFirst bool
	payload   []byte
	err       error
}

func (f *stubTradeBookFetcher) FetchTradeBook(ctx context.Context, token string, job domain.CaptureJob) ([]byte, error) {
	n := f.calls.Add(1)
	if f.gate != nil {
		select {
		case <-f.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if f.failFirst && n == 1 {
		return nil, domain.ErrUnauthorized
	}
	if f.err != nil {
		return nil, f.err
	}
	return f.payload, nil
}

type stubTokenProvider struct {
	refreshCalls atomic.Int32
}

func (t *stubTokenProvider) GetToken(_ context.Context) (string, error) {
	return "tok-initial", nil
}

func (t *stubTokenProvider) SetToken(_ context.Context, _, _ string) error {
	return nil
}

func (t *stubTokenProvider) MarkExpired(_ context.Context) error {
	return nil
}

func (t *stubTokenProvider) TryRefresh(_ context.Context) (string, error) {
	t.refreshCalls.Add(1)
	return "tok-refreshed", nil
}

func (t *stubTokenProvider) Status(_ context.Context) (*domain.TokenStatus, error) {
	return &domain.TokenStatus{Status: domain.AuthStatusActive}, nil
}

type memTradeBookLazyStore struct {
	mu     sync.Mutex
	exists bool
	saved  []storage.TradeBookResult
}

func (s *memTradeBookLazyStore) HasCaptureOrRows(_ context.Context, _, _ string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.exists, nil
}

func (s *memTradeBookLazyStore) SaveBatch(_ context.Context, items []storage.TradeBookResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.saved = append(s.saved, items...)
	s.exists = true
	return nil
}

func TestLazyTradeBookLoaderDedupRefreshAndGuards(t *testing.T) {
	payload := []byte(`{
		"message":"ok",
		"data":{
			"date":"2026-11-30",
			"previous_price":"125",
			"book":[
				{
					"price":"126",
					"buy":{"lot":"100","frequency":"2","value_raw":1260000},
					"sell":{"lot":"50","frequency":"1","value_raw":630000},
					"pre_open":{"lot":"-","frequency":"-","value_raw":0},
					"post_close":{"lot":"-","frequency":"-","value_raw":0},
					"total":{"lot":"150","frequency":"3","value_raw":1890000}
				}
			]
		}
	}`)

	// 1. Out-of-window date (< 2026-07-01) short-circuits without hitting upstream.
	fetcher := &stubTradeBookFetcher{payload: payload}
	store := &memTradeBookLazyStore{}
	loader := newLazyTradeBookLoader(fetcher, &stubTokenProvider{}, store, nil, time.FixedZone("WIB", 7*3600))
	loaded, err := loader.EnsureLoaded(context.Background(), "ACST", "2026-06-30")
	if err != nil || loaded || fetcher.calls.Load() != 0 {
		t.Fatalf("expected date guard skip: loaded=%v err=%v calls=%d", loaded, err, fetcher.calls.Load())
	}

	// 2. Concurrent callers for same (date, ticker) deduplicate into a single fetch.
	gate := make(chan struct{})
	fetcher = &stubTradeBookFetcher{gate: gate, payload: payload}
	store = &memTradeBookLazyStore{}
	loader = newLazyTradeBookLoader(fetcher, &stubTokenProvider{}, store, nil, time.FixedZone("WIB", 7*3600))

	var wg sync.WaitGroup
	results := make([]bool, 4)
	errs := make([]error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = loader.EnsureLoaded(context.Background(), "acst", "2026-11-30")
		}(i)
	}
	time.Sleep(40 * time.Millisecond)
	close(gate)
	wg.Wait()

	if fetcher.calls.Load() != 1 {
		t.Fatalf("expected 1 upstream call across 4 concurrent readers, got %d", fetcher.calls.Load())
	}
	for i := range results {
		if errs[i] != nil || !results[i] {
			t.Fatalf("caller %d got loaded=%v err=%v", i, results[i], errs[i])
		}
	}
	if len(store.saved) != 1 || len(store.saved[0].Rows) != 1 {
		t.Fatalf("expected 1 saved batch with 1 price level, got %+v", store.saved)
	}

	// 3. Subsequent call short-circuits cleanly when already stored.
	loaded, err = loader.EnsureLoaded(context.Background(), "ACST", "2026-11-30")
	if err != nil || loaded || fetcher.calls.Load() != 1 {
		t.Fatalf("expected cached short-circuit: loaded=%v err=%v calls=%d", loaded, err, fetcher.calls.Load())
	}

	// 4. 401 refreshes token once and succeeds, while upstream error returns cleanly.
	fetcher = &stubTradeBookFetcher{failFirst: true, payload: payload}
	toks := &stubTokenProvider{}
	store = &memTradeBookLazyStore{}
	loader = newLazyTradeBookLoader(fetcher, toks, store, nil, time.FixedZone("WIB", 7*3600))
	loaded, err = loader.EnsureLoaded(context.Background(), "BUMI", "2026-11-30")
	if err != nil || !loaded || toks.refreshCalls.Load() != 1 || fetcher.calls.Load() != 2 {
		t.Fatalf("expected single refresh + retry success: loaded=%v err=%v refresh=%d calls=%d",
			loaded, err, toks.refreshCalls.Load(), fetcher.calls.Load())
	}

	fetcherErr := &stubTradeBookFetcher{err: errors.New("upstream down")}
	loader = newLazyTradeBookLoader(fetcherErr, &stubTokenProvider{}, &memTradeBookLazyStore{}, nil, time.FixedZone("WIB", 7*3600))
	loaded, err = loader.EnsureLoaded(context.Background(), "BUMI", "2026-11-30")
	if err == nil || loaded {
		t.Fatalf("expected non-nil error and loaded=false, got loaded=%v err=%v", loaded, err)
	}
}
