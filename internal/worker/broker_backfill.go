package worker

import (
	"context"
	"errors"
	"fmt"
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

type BrokerBackfillStore interface {
	SaveRows(ctx context.Context, rows []domain.BrokerSummary) error
	MarkDoneBatch(ctx context.Context, tradeDate time.Time, dataType string, tickerRowCounts map[string]int) error
}

type BrokerBackfillStats struct {
	TotalDays             int
	CompletedDays         int
	TotalBrokerCalls      int
	SucceededBrokers      int64
	ZeroBrokers           int64
	FailedBrokers         int64
	RowsWritten           int64
	SkippedUnknownTickers int64
	AbortedDueToAuth      bool
}

type BrokerBackfillPool struct {
	fetcher    stockbit.BrokerActivityFetcher
	tokens     config.TokenProvider
	store      BrokerBackfillStore
	pacer      *Pacer
	cfg        *config.Config
	workers    int
	maxRetries int
	onEvent    EventHandler
}

func NewBrokerBackfillPool(
	fetcher stockbit.BrokerActivityFetcher,
	tokens config.TokenProvider,
	store BrokerBackfillStore,
	pacer *Pacer,
	cfg *config.Config,
) *BrokerBackfillPool {
	workers := 7
	maxRetries := 3
	if cfg != nil {
		if cfg.Workers > 0 {
			workers = cfg.Workers
		}
		if cfg.MaxRetries >= 0 {
			maxRetries = cfg.MaxRetries
		}
	}
	if pacer == nil {
		pacer = NewPacer(6.0, 30, 100)
	}
	return &BrokerBackfillPool{
		fetcher:    fetcher,
		tokens:     tokens,
		store:      store,
		pacer:      pacer,
		cfg:        cfg,
		workers:    workers,
		maxRetries: maxRetries,
	}
}

func (p *BrokerBackfillPool) SetEventHandler(fn EventHandler) {
	p.onEvent = fn
}

func (p *BrokerBackfillPool) emit(ev WorkerEvent) {
	if p.onEvent == nil {
		return
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now()
	}
	p.onEvent(ev)
}

func (p *BrokerBackfillPool) Run(
	ctx context.Context,
	days []planner.BrokerDayPlan,
	knownTickers map[string]struct{},
	tickerFilter []string,
) (BrokerBackfillStats, error) {
	stats := BrokerBackfillStats{TotalDays: len(days)}
	if len(days) == 0 {
		return stats, nil
	}

	token, err := p.tokens.GetToken(ctx)
	if err != nil {
		if errors.Is(err, domain.ErrUnauthorized) {
			stats.AbortedDueToAuth = true
		}
		return stats, err
	}

	brokers, err := p.fetcher.FetchBrokerList(ctx, token)
	if err != nil {
		if errors.Is(err, domain.ErrUnauthorized) {
			newTok, rErr := p.tokens.TryRefresh(ctx)
			if rErr != nil {
				stats.AbortedDueToAuth = true
				return stats, domain.ErrUnauthorized
			}
			brokers, err = p.fetcher.FetchBrokerList(ctx, newTok)
		}
		if err != nil {
			if errors.Is(err, domain.ErrUnauthorized) {
				stats.AbortedDueToAuth = true
			}
			return stats, err
		}
	}

	var filterSet map[string]struct{}
	if len(tickerFilter) > 0 {
		filterSet = make(map[string]struct{}, len(tickerFilter))
		for _, t := range tickerFilter {
			filterSet[t] = struct{}{}
		}
	}

	stats.TotalBrokerCalls = len(days) * len(brokers)
	totalWork := int64(stats.TotalBrokerCalls)

	var (
		completed   atomic.Int64
		succeeded   atomic.Int64
		zeroBrokers atomic.Int64
		failed      atomic.Int64
		rowsWritten atomic.Int64
		skippedTkr  atomic.Int64
		authAborted atomic.Bool
	)

	txType := "TRANSACTION_TYPE_NET"
	board := "MARKET_BOARD_REGULER"
	investor := "INVESTOR_TYPE_ALL"
	if p.cfg != nil {
		if p.cfg.BroksumTxType != "" {
			txType = p.cfg.BroksumTxType
		}
		if p.cfg.BroksumMarketBoard != "" {
			board = p.cfg.BroksumMarketBoard
		}
		if p.cfg.BroksumInvestorType != "" {
			investor = p.cfg.BroksumInvestorType
		}
	}

	for _, day := range days {
		if ctx.Err() != nil || authAborted.Load() {
			break
		}

		dayCounts := make(map[string]int, len(day.Tickers))
		for _, tkr := range day.Tickers {
			dayCounts[tkr] = 0
		}

		runCtx, cancel := context.WithCancel(ctx)
		var (
			countsMu sync.Mutex
			dayRows  atomic.Int64
			dayFail  atomic.Int64
			errMu    sync.Mutex
			writeErr error
		)
		setWriteErr := func(wErr error) {
			errMu.Lock()
			defer errMu.Unlock()
			if writeErr == nil {
				writeErr = wErr
			}
		}

		brokerCh := make(chan string, len(brokers))
		for _, b := range brokers {
			brokerCh <- b
		}
		close(brokerCh)

		workers := p.workers
		if workers > len(brokers) {
			workers = len(brokers)
		}
		if workers < 1 {
			workers = 1
		}

		dateStr := day.TradeDate.Format("2006-01-02")
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			workerID := i + 1
			wg.Add(1)
			go func() {
				defer wg.Done()
				for brokerCode := range brokerCh {
					if runCtx.Err() != nil {
						return
					}
					p.processBroker(
						ctx, runCtx, cancel, workerID, brokerCode, day.TradeDate, dateStr,
						txType, board, investor,
						knownTickers, filterSet,
						&countsMu, dayCounts,
						&completed, totalWork,
						&succeeded, &zeroBrokers, &failed, &rowsWritten, &dayRows, &dayFail, &skippedTkr,
						&authAborted, setWriteErr,
					)
				}
			}()
		}
		wg.Wait()
		cancel()

		errMu.Lock()
		wErr := writeErr
		errMu.Unlock()
		if wErr != nil {
			stats.SucceededBrokers = succeeded.Load()
			stats.ZeroBrokers = zeroBrokers.Load()
			stats.FailedBrokers = failed.Load()
			stats.RowsWritten = rowsWritten.Load()
			stats.SkippedUnknownTickers = skippedTkr.Load()
			stats.AbortedDueToAuth = authAborted.Load()
			return stats, wErr
		}

		if dayFail.Load() == 0 && !authAborted.Load() && ctx.Err() == nil {
			flushStart := time.Now()
			mCtx, mCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			markErr := p.store.MarkDoneBatch(mCtx, day.TradeDate, domain.DataTypeBroksum, dayCounts)
			mCancel()
			if markErr != nil {
				stats.SucceededBrokers = succeeded.Load()
				stats.ZeroBrokers = zeroBrokers.Load()
				stats.FailedBrokers = failed.Load()
				stats.RowsWritten = rowsWritten.Load()
				stats.SkippedUnknownTickers = skippedTkr.Load()
				return stats, markErr
			}
			stats.CompletedDays++
			p.emit(WorkerEvent{
				WorkerID:   0,
				Kind:       "batch_flush",
				TradeDate:  dateStr,
				Rows:       int(dayRows.Load()),
				Duration:   time.Since(flushStart),
				DoneCount:  completed.Load(),
				TotalCount: totalWork,
				Message:    fmt.Sprintf("date=%s tickers=%d rows=%d", dateStr, len(dayCounts), dayRows.Load()),
			})
		}
	}

	stats.SucceededBrokers = succeeded.Load()
	stats.ZeroBrokers = zeroBrokers.Load()
	stats.FailedBrokers = failed.Load()
	stats.RowsWritten = rowsWritten.Load()
	stats.SkippedUnknownTickers = skippedTkr.Load()
	stats.AbortedDueToAuth = authAborted.Load()

	if stats.AbortedDueToAuth {
		return stats, domain.ErrUnauthorized
	}
	if ctx.Err() != nil {
		return stats, ctx.Err()
	}
	return stats, nil
}

func (p *BrokerBackfillPool) processBroker(
	rootCtx context.Context,
	runCtx context.Context,
	cancel context.CancelFunc,
	workerID int,
	brokerCode string,
	tradeDate time.Time,
	dateStr string,
	txType, board, investor string,
	knownTickers map[string]struct{},
	filterSet map[string]struct{},
	countsMu *sync.Mutex,
	dayCounts map[string]int,
	completed *atomic.Int64,
	totalWork int64,
	succeeded, zeroBrokers, failed, rowsWritten, dayRows, dayFail, skippedTkr *atomic.Int64,
	authAborted *atomic.Bool,
	setWriteErr func(error),
) {
	var token string
	refreshAttempted := false
	attempt := 0

	for {
		if runCtx.Err() != nil {
			return
		}
		if token == "" {
			t, err := p.tokens.GetToken(runCtx)
			if err != nil {
				if errors.Is(err, domain.ErrUnauthorized) {
					p.emit(WorkerEvent{
						WorkerID:   workerID,
						Kind:       "auth_abort",
						Ticker:     brokerCode,
						TradeDate:  dateStr,
						DoneCount:  completed.Load(),
						TotalCount: totalWork,
						Message:    err.Error(),
					})
					authAborted.Store(true)
					cancel()
					return
				}
				if runCtx.Err() != nil {
					return
				}
				doneCnt := completed.Add(1)
				failed.Add(1)
				dayFail.Add(1)
				p.emit(WorkerEvent{
					WorkerID:   workerID,
					Kind:       "failed",
					Ticker:     brokerCode,
					TradeDate:  dateStr,
					Attempt:    attempt,
					MaxRetries: p.maxRetries,
					DoneCount:  doneCnt,
					TotalCount: totalWork,
					Message:    err.Error(),
				})
				return
			}
			token = t
		}

		p.emit(WorkerEvent{
			WorkerID:   workerID,
			Kind:       "fetch",
			Ticker:     brokerCode,
			TradeDate:  dateStr,
			Attempt:    attempt + 1,
			MaxRetries: p.maxRetries,
			DoneCount:  completed.Load(),
			TotalCount: totalWork,
		})

		if err := p.pacer.Wait(runCtx); err != nil {
			return
		}

		attemptStart := time.Now()
		attempt++
		raw, err := p.fetcher.FetchBrokerActivity(runCtx, token, brokerCode, tradeDate)
		if err == nil {
			rows, normErr := normalizer.NormalizeBroksum(raw, normalizer.BroksumOptions{
				FallbackTradeDate: tradeDate,
				TransactionType:   txType,
				MarketBoard:       board,
				InvestorType:      investor,
			})
			if normErr == nil {
				filtered := make([]domain.BrokerSummary, 0, len(rows))
				for _, row := range rows {
					if _, ok := knownTickers[row.Ticker]; !ok {
						skippedTkr.Add(1)
						continue
					}
					if len(filterSet) > 0 {
						if _, ok := filterSet[row.Ticker]; !ok {
							continue
						}
					}
					filtered = append(filtered, row)
				}

				if len(filtered) > 0 {
					sCtx, sCancel := context.WithTimeout(context.WithoutCancel(rootCtx), 30*time.Second)
					saveErr := p.store.SaveRows(sCtx, filtered)
					sCancel()
					if saveErr != nil {
						setWriteErr(saveErr)
						cancel()
						return
					}
					countsMu.Lock()
					for _, row := range filtered {
						if _, tracked := dayCounts[row.Ticker]; tracked {
							dayCounts[row.Ticker]++
						}
					}
					countsMu.Unlock()
					rowsWritten.Add(int64(len(filtered)))
					dayRows.Add(int64(len(filtered)))
				}

				doneCnt := completed.Add(1)
				succeeded.Add(1)
				kind := "done"
				if len(filtered) == 0 {
					zeroBrokers.Add(1)
					kind = "zero"
				}
				p.emit(WorkerEvent{
					WorkerID:   workerID,
					Kind:       kind,
					Ticker:     brokerCode,
					TradeDate:  dateStr,
					Attempt:    attempt,
					MaxRetries: p.maxRetries,
					Rows:       len(filtered),
					Duration:   time.Since(attemptStart),
					DoneCount:  doneCnt,
					TotalCount: totalWork,
				})
				return
			}
			err = normErr
		}

		if runCtx.Err() != nil {
			return
		}

		if errors.Is(err, domain.ErrUnauthorized) {
			if refreshAttempted || rootCtx.Err() != nil {
				p.emit(WorkerEvent{
					WorkerID:   workerID,
					Kind:       "auth_abort",
					Ticker:     brokerCode,
					TradeDate:  dateStr,
					DoneCount:  completed.Load(),
					TotalCount: totalWork,
					Message:    err.Error(),
				})
				authAborted.Store(true)
				cancel()
				return
			}
			refreshAttempted = true
			rCtx, rCancel := context.WithTimeout(context.WithoutCancel(rootCtx), 15*time.Second)
			newTok, rErr := p.tokens.TryRefresh(rCtx)
			rCancel()
			if rErr != nil {
				p.emit(WorkerEvent{
					WorkerID:   workerID,
					Kind:       "auth_abort",
					Ticker:     brokerCode,
					TradeDate:  dateStr,
					DoneCount:  completed.Load(),
					TotalCount: totalWork,
					Message:    rErr.Error(),
				})
				authAborted.Store(true)
				cancel()
				return
			}
			token = newTok
			attempt--
			continue
		}

		if errors.Is(err, domain.ErrRateLimited) && attempt <= p.maxRetries {
			delay := p.pacer.RateLimitDelay(attempt)
			p.pacer.TriggerCooldown(delay)
			p.emit(WorkerEvent{
				WorkerID:   workerID,
				Kind:       "cooldown",
				Ticker:     brokerCode,
				TradeDate:  dateStr,
				Attempt:    attempt,
				MaxRetries: p.maxRetries,
				Cooldown:   delay,
				Duration:   time.Since(attemptStart),
				DoneCount:  completed.Load(),
				TotalCount: totalWork,
				Message:    err.Error(),
			})
			if bErr := sleepContext(runCtx, delay); bErr != nil {
				return
			}
			continue
		}

		if isRetryableErr(err) && attempt <= p.maxRetries {
			p.emit(WorkerEvent{
				WorkerID:   workerID,
				Kind:       "retry",
				Ticker:     brokerCode,
				TradeDate:  dateStr,
				Attempt:    attempt,
				MaxRetries: p.maxRetries,
				Duration:   time.Since(attemptStart),
				DoneCount:  completed.Load(),
				TotalCount: totalWork,
				Message:    err.Error(),
			})
			if bErr := p.pacer.Backoff(runCtx, attempt); bErr != nil {
				return
			}
			continue
		}

		doneCnt := completed.Add(1)
		failed.Add(1)
		dayFail.Add(1)
		p.emit(WorkerEvent{
			WorkerID:   workerID,
			Kind:       "failed",
			Ticker:     brokerCode,
			TradeDate:  dateStr,
			Attempt:    attempt,
			MaxRetries: p.maxRetries,
			Duration:   time.Since(attemptStart),
			DoneCount:  doneCnt,
			TotalCount: totalWork,
			Message:    err.Error(),
		})
		return
	}
}

// ResolveDailyTradeDate parses rawDate (YYYY-MM-DD) or, when empty, queries the
// unthrottled broker activity PERIOD_LATEST endpoint to discover the latest published IDX date.
func ResolveDailyTradeDate(
	ctx context.Context,
	rawDate string,
	fetcher interface {
		FetchLatestBroksumDate(ctx context.Context, token string) (time.Time, error)
	},
	tokens config.TokenProvider,
) (time.Time, error) {
	trimmed := strings.TrimSpace(rawDate)
	if trimmed != "" {
		parsed, err := time.Parse("2006-01-02", trimmed)
		if err != nil {
			return time.Time{}, fmt.Errorf("invalid --date %q (expected YYYY-MM-DD): %w", rawDate, err)
		}
		return time.Date(parsed.Year(), parsed.Month(), parsed.Day(), 0, 0, 0, 0, time.UTC), nil
	}
	tok, err := tokens.GetToken(ctx)
	if err != nil {
		return time.Time{}, fmt.Errorf("get access token to resolve latest broksum date: %w", err)
	}
	dt, err := fetcher.FetchLatestBroksumDate(ctx, tok)
	if err != nil && errors.Is(err, domain.ErrUnauthorized) {
		if refreshed, refreshErr := tokens.TryRefresh(ctx); refreshErr == nil && refreshed != "" {
			dt, err = fetcher.FetchLatestBroksumDate(ctx, refreshed)
		}
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("resolve latest broksum date: %w", err)
	}
	return time.Date(dt.Year(), dt.Month(), dt.Day(), 0, 0, 0, 0, time.UTC), nil
}
