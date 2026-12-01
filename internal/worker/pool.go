package worker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"stockbit-capture/internal/adapter/stockbit"
	"stockbit-capture/internal/config"
	"stockbit-capture/internal/domain"
	"stockbit-capture/internal/normalizer"
	"stockbit-capture/internal/planner"
	"stockbit-capture/internal/storage"
)

type BroksumBatchWriter interface {
	SaveBatch(ctx context.Context, items []storage.BroksumResult) error
}

type BroksumLogMarker interface {
	MarkFailed(ctx context.Context, tradeDate time.Time, ticker, dataType, errMsg string) error
}

type BroksumRunStats struct {
	TotalJobs        int
	SucceededJobs    int64
	ZeroTradeJobs    int64
	FailedJobs       int64
	RowsWritten      int64
	AbortedDueToAuth bool
	PausedDueToQuota bool
}

type BroksumPool struct {
	fetcher    stockbit.BroksumFetcher
	tokens     config.TokenProvider
	writer     BroksumBatchWriter
	logs       BroksumLogMarker
	pacer      *Pacer
	cfg        *config.Config
	workers    int
	batchSize  int
	maxRetries int
	onEvent    EventHandler
	onNotFound func(ctx context.Context, ticker string)
}

func (p *BroksumPool) SetEventHandler(fn EventHandler) {
	p.onEvent = fn
}

func (p *BroksumPool) SetNotFoundHandler(fn func(ctx context.Context, ticker string)) {
	p.onNotFound = fn
}

func (p *BroksumPool) emit(ev WorkerEvent) {
	if p.onEvent == nil {
		return
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now()
	}
	p.onEvent(ev)
}

func NewBroksumPool(
	fetcher stockbit.BroksumFetcher,
	tokens config.TokenProvider,
	writer BroksumBatchWriter,
	logs BroksumLogMarker,
	pacer *Pacer,
	cfg *config.Config,
) *BroksumPool {
	workers := 7
	batchSize := 10
	maxRetries := 3
	if cfg != nil {
		if cfg.Workers > 0 {
			workers = cfg.Workers
		}
		if cfg.BatchSize > 0 {
			batchSize = cfg.BatchSize
		}
		if cfg.MaxRetries >= 0 {
			maxRetries = cfg.MaxRetries
		}
	}
	if pacer == nil {
		pacer = NewPacer(2.5, 150, 450)
	}
	return &BroksumPool{
		fetcher:    fetcher,
		tokens:     tokens,
		writer:     writer,
		logs:       logs,
		pacer:      pacer,
		cfg:        cfg,
		workers:    workers,
		batchSize:  batchSize,
		maxRetries: maxRetries,
	}
}

func (p *BroksumPool) Run(ctx context.Context, jobs []domain.CaptureJob) (BroksumRunStats, error) {
	stats := BroksumRunStats{TotalJobs: len(jobs)}
	if len(jobs) == 0 {
		return stats, nil
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		authAborted atomic.Bool
		succeeded   atomic.Int64
		zeroTrade   atomic.Int64
		failed      atomic.Int64
		rowsWritten atomic.Int64
		completed   atomic.Int64

		errMu    sync.Mutex
		writeErr error
	)
	totalJobs := int64(len(jobs))
	setWriteErr := func(err error) {
		errMu.Lock()
		defer errMu.Unlock()
		if writeErr == nil {
			writeErr = err
		}
	}

	jobCh := make(chan domain.CaptureJob, p.workers*2)
	resultCh := make(chan storage.BroksumResult, p.batchSize*2)
	writerDone := make(chan struct{})

	go func() {
		defer close(writerDone)
		batch := make([]storage.BroksumResult, 0, p.batchSize)
		flush := func() {
			if len(batch) == 0 {
				return
			}
			flushStart := time.Now()
			// Drain in-flight DB writes even if runCtx was canceled on 401 or SIGINT.
			flushCtx, fCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			err := p.writer.SaveBatch(flushCtx, batch)
			fCancel()
			if err != nil {
				setWriteErr(err)
				cancel()
			} else {
				batchRows := 0
				for _, item := range batch {
					succeeded.Add(1)
					if len(item.Rows) == 0 {
						zeroTrade.Add(1)
					} else {
						batchRows += len(item.Rows)
						rowsWritten.Add(int64(len(item.Rows)))
					}
				}
				p.emit(WorkerEvent{
					WorkerID:   0,
					Kind:       "batch_flush",
					Rows:       batchRows,
					Duration:   time.Since(flushStart),
					DoneCount:  completed.Load(),
					TotalCount: totalJobs,
					Message:    fmt.Sprintf("items=%d rows=%d", len(batch), batchRows),
				})
			}
			batch = batch[:0]
		}

		for res := range resultCh {
			batch = append(batch, res)
			if len(batch) >= p.batchSize {
				flush()
			}
		}
		flush()
	}()

	go func() {
		defer close(jobCh)
		for _, j := range jobs {
			select {
			case <-runCtx.Done():
				return
			case jobCh <- j:
			}
		}
	}()

	var wg sync.WaitGroup
	for i := 0; i < p.workers; i++ {
		workerID := i + 1
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-runCtx.Done():
					return
				case job, ok := <-jobCh:
					if !ok {
						return
					}
					p.processJob(ctx, runCtx, cancel, workerID, job, resultCh, &authAborted, &failed, &completed, totalJobs)
				}
			}
		}()
	}

	wg.Wait()
	close(resultCh)
	<-writerDone

	stats.SucceededJobs = succeeded.Load()
	stats.ZeroTradeJobs = zeroTrade.Load()
	stats.FailedJobs = failed.Load()
	stats.RowsWritten = rowsWritten.Load()
	stats.AbortedDueToAuth = authAborted.Load()

	errMu.Lock()
	wErr := writeErr
	errMu.Unlock()

	if wErr != nil {
		return stats, wErr
	}
	if stats.AbortedDueToAuth {
		return stats, domain.ErrUnauthorized
	}
	if ctx.Err() != nil {
		return stats, ctx.Err()
	}
	return stats, nil
}

func (p *BroksumPool) processJob(
	rootCtx context.Context,
	runCtx context.Context,
	cancel context.CancelFunc,
	workerID int,
	job domain.CaptureJob,
	resultCh chan<- storage.BroksumResult,
	authAborted *atomic.Bool,
	failed *atomic.Int64,
	completed *atomic.Int64,
	totalJobs int64,
) {
	dateStr := job.TradeDate.Format("2006-01-02")
	markFailed := func(errMsg string) {
		mCtx, mCancel := context.WithTimeout(context.WithoutCancel(rootCtx), 10*time.Second)
		_ = p.logs.MarkFailed(mCtx, job.TradeDate, job.Ticker, domain.DataTypeBroksum, errMsg)
		mCancel()
		failed.Add(1)
	}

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
						Ticker:     job.Ticker,
						TradeDate:  dateStr,
						DoneCount:  completed.Load(),
						TotalCount: totalJobs,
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
				markFailed(err.Error())
				p.emit(WorkerEvent{
					WorkerID:   workerID,
					Kind:       "failed",
					Ticker:     job.Ticker,
					TradeDate:  dateStr,
					Attempt:    attempt,
					MaxRetries: p.maxRetries,
					DoneCount:  doneCnt,
					TotalCount: totalJobs,
					Message:    err.Error(),
				})
				return
			}
			token = t
		}

		p.emit(WorkerEvent{
			WorkerID:   workerID,
			Kind:       "fetch",
			Ticker:     job.Ticker,
			TradeDate:  dateStr,
			Attempt:    attempt + 1,
			MaxRetries: p.maxRetries,
			DoneCount:  completed.Load(),
			TotalCount: totalJobs,
		})

		if err := p.pacer.Wait(runCtx); err != nil {
			return
		}

		attemptStart := time.Now()
		attempt++
		raw, err := p.fetcher.FetchBroksum(runCtx, token, job)
		if err == nil {
			opts := p.normOpts(job)
			rows, normErr := normalizer.NormalizeBroksum(raw, opts)
			if normErr == nil {
				doneCnt := completed.Add(1)
				kind := "done"
				if len(rows) == 0 {
					kind = "zero"
				}
				p.emit(WorkerEvent{
					WorkerID:   workerID,
					Kind:       kind,
					Ticker:     job.Ticker,
					TradeDate:  dateStr,
					Attempt:    attempt,
					MaxRetries: p.maxRetries,
					Rows:       len(rows),
					Duration:   time.Since(attemptStart),
					DoneCount:  doneCnt,
					TotalCount: totalJobs,
				})
				resultCh <- storage.BroksumResult{
					Job:          job,
					Rows:         rows,
					AttemptCount: attempt,
				}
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
					Ticker:     job.Ticker,
					TradeDate:  dateStr,
					DoneCount:  completed.Load(),
					TotalCount: totalJobs,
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
					Ticker:     job.Ticker,
					TradeDate:  dateStr,
					DoneCount:  completed.Load(),
					TotalCount: totalJobs,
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
				Ticker:     job.Ticker,
				TradeDate:  dateStr,
				Attempt:    attempt,
				MaxRetries: p.maxRetries,
				Cooldown:   delay,
				Duration:   time.Since(attemptStart),
				DoneCount:  completed.Load(),
				TotalCount: totalJobs,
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
				Ticker:     job.Ticker,
				TradeDate:  dateStr,
				Attempt:    attempt,
				MaxRetries: p.maxRetries,
				Duration:   time.Since(attemptStart),
				DoneCount:  completed.Load(),
				TotalCount: totalJobs,
				Message:    err.Error(),
			})
			if bErr := p.pacer.Backoff(runCtx, attempt); bErr != nil {
				return
			}
			continue
		}

		doneCnt := completed.Add(1)
		markFailed(err.Error())
		if errors.Is(err, domain.ErrNotFound) && p.onNotFound != nil {
			nfCtx, nfCancel := context.WithTimeout(context.WithoutCancel(rootCtx), 5*time.Second)
			p.onNotFound(nfCtx, job.Ticker)
			nfCancel()
		}
		p.emit(WorkerEvent{
			WorkerID:   workerID,
			Kind:       "failed",
			Ticker:     job.Ticker,
			TradeDate:  dateStr,
			Attempt:    attempt,
			MaxRetries: p.maxRetries,
			Duration:   time.Since(attemptStart),
			DoneCount:  doneCnt,
			TotalCount: totalJobs,
			Message:    err.Error(),
		})
		return
	}
}

func (p *BroksumPool) normOpts(job domain.CaptureJob) normalizer.BroksumOptions {
	opts := normalizer.BroksumOptions{
		FallbackTradeDate: job.TradeDate,
		FallbackTicker:    job.Ticker,
		TransactionType:   "TRANSACTION_TYPE_NET",
		MarketBoard:       "MARKET_BOARD_REGULER",
		InvestorType:      "INVESTOR_TYPE_ALL",
	}
	if p.cfg != nil {
		if p.cfg.BroksumTxType != "" {
			opts.TransactionType = p.cfg.BroksumTxType
		}
		if p.cfg.BroksumMarketBoard != "" {
			opts.MarketBoard = p.cfg.BroksumMarketBoard
		}
		if p.cfg.BroksumInvestorType != "" {
			opts.InvestorType = p.cfg.BroksumInvestorType
		}
	}
	return opts
}

func isRetryableErr(err error) bool {
	if errors.Is(err, domain.ErrRateLimited) || errors.Is(err, domain.ErrUpstreamFailure) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

type OrderBookStore interface {
	SaveSnapshot(ctx context.Context, snap *domain.OrderBookSnapshot, attempts int) (int64, error)
}

type OrderBookOptions struct {
	Tickers           []string
	Interval          time.Duration
	IgnoreMarketHours bool
	Mock              bool
}

type OrderBookRunStats struct {
	Cycles           int
	SnapshotsSaved   int64
	FailedCaptures   int64
	SkippedClosed    int
	AbortedDueToAuth bool
}

type OrderBookRunner struct {
	provider   stockbit.OrderBookProvider
	tokens     config.TokenProvider
	store      OrderBookStore
	logs       BroksumLogMarker
	pacer      *Pacer
	workers    int
	maxRetries int
	holidays   map[string]struct{}
	nowFn      func() time.Time
	onEvent    EventHandler
}

func (r *OrderBookRunner) SetEventHandler(fn EventHandler) {
	r.onEvent = fn
}

func (r *OrderBookRunner) emit(ev WorkerEvent) {
	if r.onEvent == nil {
		return
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now()
	}
	r.onEvent(ev)
}

func NewOrderBookRunner(
	provider stockbit.OrderBookProvider,
	tokens config.TokenProvider,
	store OrderBookStore,
	logs BroksumLogMarker,
	pacer *Pacer,
	cfg *config.Config,
) *OrderBookRunner {
	workers := 7
	maxRetries := 3
	var holidays map[string]struct{}
	if cfg != nil {
		if cfg.Workers > 0 {
			workers = cfg.Workers
		}
		if cfg.MaxRetries >= 0 {
			maxRetries = cfg.MaxRetries
		}
		holidays = cfg.MarketHolidays
	}
	if pacer == nil {
		pacer = NewPacer(2.5, 150, 450)
	}
	return &OrderBookRunner{
		provider:   provider,
		tokens:     tokens,
		store:      store,
		logs:       logs,
		pacer:      pacer,
		workers:    workers,
		maxRetries: maxRetries,
		holidays:   holidays,
		nowFn:      time.Now,
	}
}

func (r *OrderBookRunner) Run(ctx context.Context, opts OrderBookOptions) (OrderBookRunStats, error) {
	var stats OrderBookRunStats
	if len(opts.Tickers) == 0 {
		return stats, fmt.Errorf("no tickers provided for orderbook capture")
	}

	executeCycle := func() error {
		if !opts.IgnoreMarketHours && !planner.IsIDXMarketOpen(r.nowFn(), r.holidays) {
			stats.SkippedClosed++
			return nil
		}
		saved, failed, authAborted, err := r.runCycle(ctx, opts)
		stats.Cycles++
		stats.SnapshotsSaved += saved
		stats.FailedCaptures += failed
		if authAborted {
			stats.AbortedDueToAuth = true
		}
		return err
	}

	if err := executeCycle(); err != nil {
		return stats, err
	}
	if opts.Interval <= 0 {
		return stats, nil
	}

	ticker := time.NewTicker(opts.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return stats, ctx.Err()
		case <-ticker.C:
			if err := executeCycle(); err != nil {
				return stats, err
			}
		}
	}
}

func (r *OrderBookRunner) runCycle(ctx context.Context, opts OrderBookOptions) (int64, int64, bool, error) {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		saved       atomic.Int64
		failed      atomic.Int64
		completed   atomic.Int64
		authAborted atomic.Bool
	)
	totalTickers := int64(len(opts.Tickers))

	jobCh := make(chan string, len(opts.Tickers))
	for _, t := range opts.Tickers {
		jobCh <- t
	}
	close(jobCh)

	workers := r.workers
	if workers > len(opts.Tickers) {
		workers = len(opts.Tickers)
	}
	if workers < 1 {
		workers = 1
	}

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		workerID := i + 1
		wg.Add(1)
		go func() {
			defer wg.Done()
			for tkr := range jobCh {
				if runCtx.Err() != nil {
					return
				}
				r.captureTicker(ctx, runCtx, cancel, workerID, tkr, opts.Mock, &saved, &failed, &completed, totalTickers, &authAborted)
			}
		}()
	}
	wg.Wait()

	if authAborted.Load() {
		return saved.Load(), failed.Load(), true, domain.ErrUnauthorized
	}
	if ctx.Err() != nil {
		return saved.Load(), failed.Load(), false, ctx.Err()
	}
	return saved.Load(), failed.Load(), false, nil
}

func (r *OrderBookRunner) captureTicker(
	rootCtx context.Context,
	runCtx context.Context,
	cancel context.CancelFunc,
	workerID int,
	ticker string,
	mock bool,
	saved *atomic.Int64,
	failed *atomic.Int64,
	completed *atomic.Int64,
	totalTickers int64,
	authAborted *atomic.Bool,
) {
	dateStr := r.nowFn().Format("2006-01-02")
	markFailed := func(errMsg string) {
		if r.logs != nil {
			nowWIB := r.nowFn()
			loc, err := time.LoadLocation("Asia/Jakarta")
			if err == nil {
				nowWIB = nowWIB.In(loc)
			}
			tradeDate := time.Date(nowWIB.Year(), nowWIB.Month(), nowWIB.Day(), 0, 0, 0, 0, time.UTC)
			mCtx, mCancel := context.WithTimeout(context.WithoutCancel(rootCtx), 10*time.Second)
			_ = r.logs.MarkFailed(mCtx, tradeDate, ticker, domain.DataTypeOrderBook, errMsg)
			mCancel()
		}
		failed.Add(1)
	}

	var token string
	refreshAttempted := false
	attempt := 0

	for {
		if runCtx.Err() != nil {
			return
		}
		if !mock && token == "" {
			if r.tokens == nil {
				r.emit(WorkerEvent{WorkerID: workerID, Kind: "auth_abort", Ticker: ticker, TradeDate: dateStr, DoneCount: completed.Load(), TotalCount: totalTickers, Message: "missing token provider"})
				authAborted.Store(true)
				cancel()
				return
			}
			t, err := r.tokens.GetToken(runCtx)
			if err != nil {
				if errors.Is(err, domain.ErrUnauthorized) {
					r.emit(WorkerEvent{WorkerID: workerID, Kind: "auth_abort", Ticker: ticker, TradeDate: dateStr, DoneCount: completed.Load(), TotalCount: totalTickers, Message: err.Error()})
					authAborted.Store(true)
					cancel()
					return
				}
				if runCtx.Err() != nil {
					return
				}
				doneCnt := completed.Add(1)
				markFailed(err.Error())
				r.emit(WorkerEvent{WorkerID: workerID, Kind: "failed", Ticker: ticker, TradeDate: dateStr, Attempt: attempt, MaxRetries: r.maxRetries, DoneCount: doneCnt, TotalCount: totalTickers, Message: err.Error()})
				return
			}
			token = t
		}

		r.emit(WorkerEvent{WorkerID: workerID, Kind: "fetch", Ticker: ticker, TradeDate: dateStr, Attempt: attempt + 1, MaxRetries: r.maxRetries, DoneCount: completed.Load(), TotalCount: totalTickers})
		if !mock {
			if err := r.pacer.Wait(runCtx); err != nil {
				return
			}
		}

		attemptStart := time.Now()
		attempt++
		raw, err := r.provider.FetchOrderBook(runCtx, token, ticker)
		if err == nil {
			snap, normErr := normalizer.NormalizeOrderBook(raw, ticker, r.nowFn())
			if normErr != nil {
				doneCnt := completed.Add(1)
				msg := fmt.Sprintf("normalize orderbook: %v", normErr)
				markFailed(msg)
				r.emit(WorkerEvent{WorkerID: workerID, Kind: "failed", Ticker: ticker, TradeDate: dateStr, Attempt: attempt, MaxRetries: r.maxRetries, Duration: time.Since(attemptStart), DoneCount: doneCnt, TotalCount: totalTickers, Message: msg})
				return
			}
			sCtx, sCancel := context.WithTimeout(context.WithoutCancel(rootCtx), 15*time.Second)
			_, saveErr := r.store.SaveSnapshot(sCtx, snap, attempt)
			sCancel()
			if saveErr != nil {
				doneCnt := completed.Add(1)
				msg := fmt.Sprintf("save orderbook: %v", saveErr)
				markFailed(msg)
				r.emit(WorkerEvent{WorkerID: workerID, Kind: "failed", Ticker: ticker, TradeDate: dateStr, Attempt: attempt, MaxRetries: r.maxRetries, Duration: time.Since(attemptStart), DoneCount: doneCnt, TotalCount: totalTickers, Message: msg})
				return
			}
			saved.Add(1)
			doneCnt := completed.Add(1)
			r.emit(WorkerEvent{
				WorkerID:   workerID,
				Kind:       "done",
				Ticker:     ticker,
				TradeDate:  dateStr,
				Attempt:    attempt,
				MaxRetries: r.maxRetries,
				Rows:       len(snap.Levels),
				Duration:   time.Since(attemptStart),
				DoneCount:  doneCnt,
				TotalCount: totalTickers,
				Message:    fmt.Sprintf("last=%s bid=%d ask=%d", snap.LastPrice.String(), snap.TotalBidLot, snap.TotalAskLot),
			})
			return
		}

		if runCtx.Err() != nil {
			return
		}

		if !mock && errors.Is(err, domain.ErrUnauthorized) {
			if refreshAttempted || rootCtx.Err() != nil || r.tokens == nil {
				r.emit(WorkerEvent{WorkerID: workerID, Kind: "auth_abort", Ticker: ticker, TradeDate: dateStr, DoneCount: completed.Load(), TotalCount: totalTickers, Message: err.Error()})
				authAborted.Store(true)
				cancel()
				return
			}
			refreshAttempted = true
			rCtx, rCancel := context.WithTimeout(context.WithoutCancel(rootCtx), 15*time.Second)
			newTok, rErr := r.tokens.TryRefresh(rCtx)
			rCancel()
			if rErr != nil {
				r.emit(WorkerEvent{WorkerID: workerID, Kind: "auth_abort", Ticker: ticker, TradeDate: dateStr, DoneCount: completed.Load(), TotalCount: totalTickers, Message: rErr.Error()})
				authAborted.Store(true)
				cancel()
				return
			}
			token = newTok
			attempt--
			continue
		}

		if !mock && errors.Is(err, domain.ErrRateLimited) && attempt <= r.maxRetries {
			delay := r.pacer.RateLimitDelay(attempt)
			r.pacer.TriggerCooldown(delay)
			r.emit(WorkerEvent{WorkerID: workerID, Kind: "cooldown", Ticker: ticker, TradeDate: dateStr, Attempt: attempt, MaxRetries: r.maxRetries, Cooldown: delay, Duration: time.Since(attemptStart), DoneCount: completed.Load(), TotalCount: totalTickers, Message: err.Error()})
			if bErr := sleepContext(runCtx, delay); bErr != nil {
				return
			}
			continue
		}

		if isRetryableErr(err) && attempt <= r.maxRetries {
			r.emit(WorkerEvent{WorkerID: workerID, Kind: "retry", Ticker: ticker, TradeDate: dateStr, Attempt: attempt, MaxRetries: r.maxRetries, Duration: time.Since(attemptStart), DoneCount: completed.Load(), TotalCount: totalTickers, Message: err.Error()})
			if bErr := r.pacer.Backoff(runCtx, attempt); bErr != nil {
				return
			}
			continue
		}

		doneCnt := completed.Add(1)
		markFailed(err.Error())
		r.emit(WorkerEvent{WorkerID: workerID, Kind: "failed", Ticker: ticker, TradeDate: dateStr, Attempt: attempt, MaxRetries: r.maxRetries, Duration: time.Since(attemptStart), DoneCount: doneCnt, TotalCount: totalTickers, Message: err.Error()})
		return
	}
}
