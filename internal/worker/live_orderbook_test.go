package worker

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"stockbit-capture/internal/config"
	"stockbit-capture/internal/domain"
)

type stubLiveOBProvider struct {
	calls   atomic.Int32
	payload []byte
}

func (p *stubLiveOBProvider) FetchOrderBook(_ context.Context, _ string, ticker string) ([]byte, error) {
	p.calls.Add(1)
	if len(p.payload) > 0 {
		return p.payload, nil
	}
	return []byte(fmt.Sprintf(`{"data":{"symbol":%q,"lastprice":6075,"previous":5950,"bid":[{"price":"6050","volume":"100000","que_num":"10"}],"offer":[{"price":"6075","volume":"200000","que_num":"20"}]}}`, ticker)), nil
}

type stubLiveTokenProvider struct{}

func (t *stubLiveTokenProvider) GetToken(_ context.Context) (string, error) { return "tok", nil }
func (t *stubLiveTokenProvider) SetToken(_ context.Context, _, _ string) error {
	return nil
}
func (t *stubLiveTokenProvider) MarkExpired(_ context.Context) error          { return nil }
func (t *stubLiveTokenProvider) TryRefresh(_ context.Context) (string, error) { return "tok2", nil }
func (t *stubLiveTokenProvider) Status(_ context.Context) (*domain.TokenStatus, error) {
	return &domain.TokenStatus{Status: domain.AuthStatusActive}, nil
}

func TestLiveOrderBookServiceClosedMarketBlocksAndDeduplicates(t *testing.T) {
	wib := time.FixedZone("WIB", 7*3600)
	provider := &stubLiveOBProvider{}
	store := &fakeOrderBookStore{}
	cfg := &config.Config{
		OrderBookLivePollSec:     5,
		OrderBookSnapshotSaveSec: 60,
	}
	svc := NewLiveOrderBookService(provider, &stubLiveTokenProvider{}, store, fastPacer(), cfg)

	// 1. Closed market (Monday 19:00 WIB): zero upstream calls and PinSnapshot rejected.
	now := time.Date(2026, 11, 23, 19, 0, 0, 0, wib)
	svc.nowFn = func() time.Time { return now }
	svc.Register("BBCA")
	svc.runOnce(context.Background())
	if provider.calls.Load() != 0 {
		t.Fatalf("expected 0 fetches outside market hours, got %d", provider.calls.Load())
	}
	if _, err := svc.PinSnapshot(context.Background(), "BBCA"); err == nil {
		t.Fatal("expected PinSnapshot error outside active market hours")
	}

	// 2. Open market (Monday 10:00 WIB): first poll fetches & saves initial snapshot.
	now = time.Date(2026, 11, 23, 10, 0, 0, 0, wib)
	svc.runOnce(context.Background())
	if provider.calls.Load() != 1 {
		t.Fatalf("expected 1 fetch during market hours, got %d", provider.calls.Load())
	}
	if len(store.snapshots) != 1 {
		t.Fatalf("expected 1 initial snapshot persisted, got %d", len(store.snapshots))
	}
	entry, ok := svc.GetCached("BBCA")
	if !ok || entry.Snapshot == nil || entry.Snapshot.TotalBidLot != 1000 || entry.Snapshot.TotalAskLot != 2000 {
		t.Fatalf("unexpected cached snapshot: ok=%v entry=%+v", ok, entry)
	}

	// 3. After 5s: fetches into RAM, skips DB write because 60s save interval hasn't elapsed.
	now = now.Add(5 * time.Second)
	svc.runOnce(context.Background())
	if provider.calls.Load() != 2 {
		t.Fatalf("expected second fetch after 5s, got %d", provider.calls.Load())
	}
	if len(store.snapshots) != 1 {
		t.Fatalf("expected still 1 DB snapshot before 60s, got %d", len(store.snapshots))
	}

	// 4. After 65s with unchanged book hash: skips duplicate DB write.
	now = now.Add(60 * time.Second)
	svc.Register("BBCA") // keep active within 30s TTL
	svc.runOnce(context.Background())
	if provider.calls.Load() != 3 {
		t.Fatalf("expected third fetch after 60s, got %d", provider.calls.Load())
	}
	if len(store.snapshots) != 1 {
		t.Fatalf("expected unchanged hash to skip DB write, got %d", len(store.snapshots))
	}

	// 5. After 60s with changed book: writes new DB snapshot.
	now = now.Add(60 * time.Second)
	svc.Register("BBCA")
	provider.payload = []byte(`{"data":{"symbol":"BBCA","lastprice":6100,"previous":5950,"bid":[{"price":"6075","volume":"150000","que_num":"12"}],"offer":[{"price":"6100","volume":"180000","que_num":"15"}]}}`)
	svc.runOnce(context.Background())
	if len(store.snapshots) != 2 {
		t.Fatalf("expected changed book after 60s to persist 2nd snapshot, got %d", len(store.snapshots))
	}

	// 6. Manual PinSnapshot bypasses timer & hash dedup and saves immediately.
	snapID, err := svc.PinSnapshot(context.Background(), "BBCA")
	if err != nil || snapID != 3 || len(store.snapshots) != 3 {
		t.Fatalf("PinSnapshot = (%d, %v), total snapshots=%d, want (3, nil)", snapID, err, len(store.snapshots))
	}
}

func TestLiveOrderBookServiceCapAndTTLCleanup(t *testing.T) {
	wib := time.FixedZone("WIB", 7*3600)
	now := time.Date(2026, 11, 23, 10, 0, 0, 0, wib)
	svc := NewLiveOrderBookService(&stubLiveOBProvider{}, &stubLiveTokenProvider{}, &fakeOrderBookStore{}, fastPacer(), nil)
	svc.nowFn = func() time.Time { return now }

	tickers := []string{"BBCA", "BBRI", "BMRI", "TLKM", "ASII", "BUMI"}
	for _, tkr := range tickers {
		now = now.Add(time.Second)
		svc.Register(tkr)
	}
	// Adding a 7th ticker immediately evicts the stalest one (BBCA) while keeping cap <= 6.
	now = now.Add(time.Second)
	svc.Register("ADRO")

	svc.mu.RLock()
	_, hasBBCA := svc.active["BBCA"]
	_, hasADRO := svc.active["ADRO"]
	activeCount := len(svc.active)
	svc.mu.RUnlock()

	if activeCount != 6 || hasBBCA || !hasADRO {
		t.Fatalf("unexpected eviction state: count=%d hasBBCA=%v hasADRO=%v", activeCount, hasBBCA, hasADRO)
	}

	// Advancing past 30s inactivity TTL clears all stale tickers on runOnce.
	now = now.Add(35 * time.Second)
	svc.runOnce(context.Background())

	svc.mu.RLock()
	remaining := len(svc.active)
	svc.mu.RUnlock()
	if remaining != 0 {
		t.Fatalf("expected 0 active tickers after TTL expiry, got %d", remaining)
	}
}
