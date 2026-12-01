package web

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"stockbit-capture/internal/adapter/stockbit"
	"stockbit-capture/internal/config"
	"stockbit-capture/internal/domain"
	"stockbit-capture/internal/normalizer"
	"stockbit-capture/internal/storage"
	"stockbit-capture/internal/worker"
)

const minTradeBookDate = "2026-07-01"

type TradeBookFetcher interface {
	FetchTradeBook(ctx context.Context, token string, job domain.CaptureJob) ([]byte, error)
}

type TradeBookLazyStore interface {
	HasCaptureOrRows(ctx context.Context, ticker, tradeDate string) (bool, error)
	SaveBatch(ctx context.Context, items []storage.TradeBookResult) error
}

type inflightTradeBook struct {
	done   chan struct{}
	loaded bool
	err    error
}

// LazyTradeBookLoader fetches and caches a single ticker/date Trade Book on demand
// when a user opens /done-details for a long-tail stock or uncaptured historical date.
type LazyTradeBookLoader struct {
	fetcher TradeBookFetcher
	tokens  config.TokenProvider
	store   TradeBookLazyStore
	pacer   *worker.Pacer
	wibLoc  *time.Location

	mu       sync.Mutex
	inflight map[string]*inflightTradeBook
}

// NewLazyTradeBookLoader constructs a LazyTradeBookLoader backed by Stockbit and PostgreSQL.
func NewLazyTradeBookLoader(cfg *config.Config, pool *pgxpool.Pool, tokens config.TokenProvider) *LazyTradeBookLoader {
	loc, err := time.LoadLocation("Asia/Jakarta")
	if err != nil {
		loc = time.FixedZone("WIB", 7*3600)
	}
	pacer := worker.NewPacer(cfg.TradeBookRPS, cfg.JitterMinMS, cfg.JitterMaxMS)
	pacer.SetSoftCooldown(time.Duration(cfg.SoftThrottleCooldownSec) * time.Second)
	return newLazyTradeBookLoader(
		stockbit.NewClient(cfg, nil),
		tokens,
		storage.NewTradeBookRepo(pool),
		pacer,
		loc,
	)
}

func newLazyTradeBookLoader(
	fetcher TradeBookFetcher,
	tokens config.TokenProvider,
	store TradeBookLazyStore,
	pacer *worker.Pacer,
	wibLoc *time.Location,
) *LazyTradeBookLoader {
	if wibLoc == nil {
		wibLoc = time.FixedZone("WIB", 7*3600)
	}
	return &LazyTradeBookLoader{
		fetcher:  fetcher,
		tokens:   tokens,
		store:    store,
		pacer:    pacer,
		wibLoc:   wibLoc,
		inflight: make(map[string]*inflightTradeBook),
	}
}

// EnsureLoaded checks whether Trade Book data (or a DONE checkpoint) already exists for
// (ticker, tradeDate). If absent and within Stockbit's Trade Book window, it fetches once
// (deduplicating concurrent callers under a 5s timeout) and persists into PostgreSQL.
func (l *LazyTradeBookLoader) EnsureLoaded(ctx context.Context, ticker, tradeDate string) (bool, error) {
	if l == nil || l.fetcher == nil || l.tokens == nil || l.store == nil {
		return false, nil
	}
	tkr := strings.ToUpper(strings.TrimSpace(ticker))
	dateStr := strings.TrimSpace(tradeDate)
	if tkr == "" || dateStr == "" {
		return false, nil
	}
	dt, err := time.Parse("2006-01-02", dateStr)
	if err != nil {
		return false, nil
	}
	todayWIB := time.Now().In(l.wibLoc).Format("2006-01-02")
	if dateStr < minTradeBookDate || dateStr > todayWIB {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}

	key := dateStr + "|" + tkr
	l.mu.Lock()
	if existing, ok := l.inflight[key]; ok {
		l.mu.Unlock()
		select {
		case <-existing.done:
			return existing.loaded, existing.err
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	entry := &inflightTradeBook{done: make(chan struct{})}
	l.inflight[key] = entry
	l.mu.Unlock()

	defer func() {
		l.mu.Lock()
		delete(l.inflight, key)
		l.mu.Unlock()
		close(entry.done)
	}()

	fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	loaded, fetchErr := l.fetchAndPersist(fetchCtx, tkr, dt, dateStr)
	entry.loaded = loaded
	entry.err = fetchErr
	return loaded, fetchErr
}

func (l *LazyTradeBookLoader) fetchAndPersist(ctx context.Context, tkr string, dt time.Time, dateStr string) (bool, error) {
	exists, err := l.store.HasCaptureOrRows(ctx, tkr, dateStr)
	if err != nil {
		return false, err
	}
	if exists {
		return false, nil
	}

	if l.pacer != nil {
		if err := l.pacer.Wait(ctx); err != nil {
			return false, err
		}
	}

	tok, err := l.tokens.GetToken(ctx)
	if err != nil {
		return false, err
	}

	job := domain.CaptureJob{
		TradeDate: dt,
		Ticker:    tkr,
		DataType:  domain.DataTypeTradeBook,
	}
	raw, err := l.fetcher.FetchTradeBook(ctx, tok, job)
	if err != nil && errors.Is(err, domain.ErrUnauthorized) {
		if refreshed, refErr := l.tokens.TryRefresh(ctx); refErr == nil && refreshed != "" {
			raw, err = l.fetcher.FetchTradeBook(ctx, refreshed, job)
		}
	}
	if err != nil {
		return false, err
	}

	levels, err := normalizer.NormalizeTradeBook(raw, normalizer.TradeBookOptions{
		FallbackTradeDate: dt,
		FallbackTicker:    tkr,
	})
	if err != nil {
		return false, err
	}

	if err := l.store.SaveBatch(ctx, []storage.TradeBookResult{{
		Job:          job,
		Rows:         levels,
		AttemptCount: 1,
	}}); err != nil {
		return false, err
	}
	return len(levels) > 0, nil
}
