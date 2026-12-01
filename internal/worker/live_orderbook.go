package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"stockbit-capture/internal/adapter/stockbit"
	"stockbit-capture/internal/config"
	"stockbit-capture/internal/domain"
	"stockbit-capture/internal/normalizer"
	"stockbit-capture/internal/planner"
)

// LiveBookEntry holds the latest normalized snapshot and persistence tracking for one ticker.
type LiveBookEntry struct {
	Snapshot          *domain.OrderBookSnapshot
	Hash              string
	LastPersistedHash string
	LastFetchedAt     time.Time
	LastPersistedAt   time.Time
	LastError         string
}

// LiveOrderBookService polls actively viewed tickers during IDX market hours into RAM
// (default 5s) and archives changed books to PostgreSQL at a coarser cadence (default 60s).
type LiveOrderBookService struct {
	provider      stockbit.OrderBookProvider
	tokens        config.TokenProvider
	store         OrderBookStore
	pacer         *Pacer
	pollInterval  time.Duration
	saveInterval  time.Duration
	inactivityTTL time.Duration
	maxActive     int
	holidays      map[string]struct{}
	nowFn         func() time.Time

	mu      sync.RWMutex
	active  map[string]time.Time
	cache   map[string]LiveBookEntry
	wakeCh  chan struct{}
	started atomic.Bool
}

func NewLiveOrderBookService(
	provider stockbit.OrderBookProvider,
	tokens config.TokenProvider,
	store OrderBookStore,
	pacer *Pacer,
	cfg *config.Config,
) *LiveOrderBookService {
	pollSec := 5
	saveSec := 60
	var holidays map[string]struct{}
	if cfg != nil {
		if cfg.OrderBookLivePollSec > 0 {
			pollSec = cfg.OrderBookLivePollSec
		}
		if cfg.OrderBookSnapshotSaveSec > 0 {
			saveSec = cfg.OrderBookSnapshotSaveSec
		}
		holidays = cfg.MarketHolidays
	}
	if pacer == nil {
		pacer = NewPacer(6.0, 30, 100)
	}
	return &LiveOrderBookService{
		provider:      provider,
		tokens:        tokens,
		store:         store,
		pacer:         pacer,
		pollInterval:  time.Duration(pollSec) * time.Second,
		saveInterval:  time.Duration(saveSec) * time.Second,
		inactivityTTL: 30 * time.Second,
		maxActive:     6,
		holidays:      holidays,
		nowFn:         time.Now,
		active:        make(map[string]time.Time),
		cache:         make(map[string]LiveBookEntry),
		wakeCh:        make(chan struct{}, 1),
	}
}

// Start launches the decoupled background polling loop once.
func (s *LiveOrderBookService) Start(ctx context.Context) {
	if s == nil || !s.started.CompareAndSwap(false, true) {
		return
	}
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.runOnce(ctx)
			case <-s.wakeCh:
				s.runOnce(ctx)
			}
		}
	}()
}

// Register marks ticker as actively viewed by the UI. If the active registry is full (max 6)
// and ticker is new, the least-recently-polled ticker is evicted so card swaps stay immediate.
func (s *LiveOrderBookService) Register(ticker string) bool {
	if s == nil {
		return false
	}
	tkr := strings.ToUpper(strings.TrimSpace(ticker))
	if tkr == "" {
		return false
	}

	now := s.nowFn()
	s.mu.Lock()
	s.pruneExpiredLocked(now)
	if _, exists := s.active[tkr]; !exists && len(s.active) >= s.maxActive {
		var oldestKey string
		var oldestTime time.Time
		for k, seen := range s.active {
			if oldestKey == "" || seen.Before(oldestTime) {
				oldestKey = k
				oldestTime = seen
			}
		}
		if oldestKey != "" {
			delete(s.active, oldestKey)
		}
	}
	s.active[tkr] = now
	s.mu.Unlock()

	select {
	case s.wakeCh <- struct{}{}:
	default:
	}
	return true
}

// Unregister removes ticker immediately from the live polling loop.
func (s *LiveOrderBookService) Unregister(ticker string) {
	if s == nil {
		return
	}
	tkr := strings.ToUpper(strings.TrimSpace(ticker))
	if tkr == "" {
		return
	}
	s.mu.Lock()
	delete(s.active, tkr)
	s.mu.Unlock()
}

// GetCached returns the latest in-memory entry for ticker.
func (s *LiveOrderBookService) GetCached(ticker string) (LiveBookEntry, bool) {
	if s == nil {
		return LiveBookEntry{}, false
	}
	tkr := strings.ToUpper(strings.TrimSpace(ticker))
	s.mu.RLock()
	entry, ok := s.cache[tkr]
	s.mu.RUnlock()
	return entry, ok
}

// IsMarketOpen reports whether IDX active orderbook hours apply right now.
func (s *LiveOrderBookService) IsMarketOpen() bool {
	if s == nil {
		return false
	}
	return planner.IsIDXMarketOpen(s.nowFn(), s.holidays)
}

// PinSnapshot forces immediate persistence of the currently cached live snapshot,
// bypassing the 60s save cadence and hash deduplication. Blocked when market is closed.
func (s *LiveOrderBookService) PinSnapshot(ctx context.Context, ticker string) (int64, error) {
	if s == nil || s.store == nil {
		return 0, fmt.Errorf("orderbook persistence unavailable")
	}
	if !s.IsMarketOpen() {
		return 0, fmt.Errorf("market closed: live pin disabled outside IDX active hours")
	}
	tkr := strings.ToUpper(strings.TrimSpace(ticker))
	if tkr == "" {
		return 0, fmt.Errorf("ticker is required")
	}

	s.mu.RLock()
	entry, ok := s.cache[tkr]
	s.mu.RUnlock()
	if !ok || entry.Snapshot == nil {
		return 0, fmt.Errorf("no live snapshot cached yet for %s", tkr)
	}

	snapID, err := s.store.SaveSnapshot(ctx, entry.Snapshot, 1)
	if err != nil {
		return 0, err
	}

	now := s.nowFn()
	s.mu.Lock()
	if cur, exists := s.cache[tkr]; exists && cur.Hash == entry.Hash {
		cur.LastPersistedHash = entry.Hash
		cur.LastPersistedAt = now
		cur.LastError = ""
		s.cache[tkr] = cur
	}
	s.mu.Unlock()
	return snapID, nil
}

func (s *LiveOrderBookService) pruneExpiredLocked(now time.Time) {
	for k, seen := range s.active {
		if now.Sub(seen) > s.inactivityTTL {
			delete(s.active, k)
		}
	}
}

func (s *LiveOrderBookService) runOnce(ctx context.Context) {
	if s.provider == nil {
		return
	}
	now := s.nowFn()
	if !planner.IsIDXMarketOpen(now, s.holidays) {
		s.mu.Lock()
		s.pruneExpiredLocked(now)
		s.mu.Unlock()
		return
	}

	s.mu.Lock()
	s.pruneExpiredLocked(now)
	var due []string
	for tkr := range s.active {
		entry := s.cache[tkr]
		if entry.LastFetchedAt.IsZero() || now.Sub(entry.LastFetchedAt) >= s.pollInterval {
			due = append(due, tkr)
		}
	}
	s.mu.Unlock()

	if len(due) == 0 {
		return
	}
	sort.Strings(due)

	for _, tkr := range due {
		if ctx.Err() != nil || !planner.IsIDXMarketOpen(s.nowFn(), s.holidays) {
			return
		}
		s.pollTicker(ctx, tkr)
	}
}

func (s *LiveOrderBookService) pollTicker(ctx context.Context, tkr string) {
	recordErr := func(msg string) {
		now := s.nowFn()
		s.mu.Lock()
		entry := s.cache[tkr]
		entry.LastFetchedAt = now
		entry.LastError = msg
		s.cache[tkr] = entry
		s.mu.Unlock()
	}

	if s.pacer != nil {
		if err := s.pacer.Wait(ctx); err != nil {
			return
		}
	}

	var token string
	if s.tokens != nil {
		tok, err := s.tokens.GetToken(ctx)
		if err != nil {
			recordErr(err.Error())
			return
		}
		token = tok
	}

	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	raw, err := s.provider.FetchOrderBook(reqCtx, token, tkr)
	cancel()

	if err != nil && errors.Is(err, domain.ErrUnauthorized) && s.tokens != nil {
		rCtx, rCancel := context.WithTimeout(ctx, 10*time.Second)
		newTok, rErr := s.tokens.TryRefresh(rCtx)
		rCancel()
		if rErr == nil && newTok != "" {
			reqCtx2, cancel2 := context.WithTimeout(ctx, 10*time.Second)
			raw, err = s.provider.FetchOrderBook(reqCtx2, newTok, tkr)
			cancel2()
		} else if rErr != nil {
			recordErr(rErr.Error())
			return
		}
	}

	if err != nil {
		if errors.Is(err, domain.ErrRateLimited) && s.pacer != nil {
			s.pacer.TriggerCooldown(s.pacer.RateLimitDelay(1))
		}
		recordErr(err.Error())
		return
	}

	now := s.nowFn()
	snap, err := normalizer.NormalizeOrderBook(raw, tkr, now)
	if err != nil {
		if errors.Is(err, domain.ErrRateLimited) && s.pacer != nil {
			s.pacer.TriggerCooldown(s.pacer.RateLimitDelay(1))
		}
		recordErr(err.Error())
		return
	}

	hash := hashOrderBookSnapshot(snap)

	s.mu.Lock()
	prev := s.cache[tkr]
	entry := LiveBookEntry{
		Snapshot:          snap,
		Hash:              hash,
		LastPersistedHash: prev.LastPersistedHash,
		LastFetchedAt:     now,
		LastPersistedAt:   prev.LastPersistedAt,
		LastError:         "",
	}
	shouldPersist := s.store != nil && (prev.LastPersistedAt.IsZero() || now.Sub(prev.LastPersistedAt) >= s.saveInterval)
	hashChanged := hash != prev.LastPersistedHash
	if shouldPersist && !hashChanged {
		entry.LastPersistedAt = now
	}
	s.cache[tkr] = entry
	s.mu.Unlock()

	if !shouldPersist || !hashChanged {
		return
	}

	sCtx, sCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	_, saveErr := s.store.SaveSnapshot(sCtx, snap, 1)
	sCancel()

	s.mu.Lock()
	cur := s.cache[tkr]
	if saveErr != nil {
		cur.LastError = fmt.Sprintf("snapshot save failed: %v", saveErr)
	} else {
		cur.LastPersistedAt = now
		if cur.Hash == hash {
			cur.LastPersistedHash = hash
		}
	}
	s.cache[tkr] = cur
	s.mu.Unlock()
}

func hashOrderBookSnapshot(snap *domain.OrderBookSnapshot) string {
	if snap == nil {
		return ""
	}
	h := sha256.New()
	fmt.Fprintf(h, "%s|%s|%s|%d\n", snap.Ticker, snap.LastPrice.StringFixed(2), snap.IEP.StringFixed(2), snap.IEV)
	for _, lv := range snap.Levels {
		fmt.Fprintf(h, "%s|%d|%s|%d|%d\n", lv.Side, lv.LevelRank, lv.Price.StringFixed(2), lv.VolumeLot, lv.QueueCount)
	}
	return hex.EncodeToString(h.Sum(nil))
}
