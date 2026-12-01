package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"stockbit-capture/internal/adapter/stockbit"
	"stockbit-capture/internal/config"
	"stockbit-capture/internal/domain"
	"stockbit-capture/internal/normalizer"
	"stockbit-capture/internal/storage"
)

type TradeBookBatchWriter interface {
	SaveBatch(ctx context.Context, items []storage.TradeBookResult) error
}

type TradeBookPool struct {
	fetcher    stockbit.TradeBookFetcher
	tokens     config.TokenProvider
	writer     TradeBookBatchWriter
	logs       BroksumLogMarker
	pacer      *Pacer
	workers    int
	batchSize  int
	maxRetries int
	onEvent    EventHandler
	onNotFound func(ctx context.Context, ticker string)
}

func NewTradeBookPool(
	fetcher stockbit.TradeBookFetcher,
	tokens config.TokenProvider,
	writer TradeBookBatchWriter,
	logs BroksumLogMarker,
	pacer *Pacer,
	cfg *config.Config,
) *TradeBookPool {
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
		pacer = NewPacer(6.0, 30, 100)
	}
	return &TradeBookPool{
		fetcher:    fetcher,
		tokens:     tokens,
		writer:     writer,
		logs:       logs,
		pacer:      pacer,
		workers:    workers,
		batchSize:  batchSize,
		maxRetries: maxRetries,
	}
}

func (p *TradeBookPool) SetEventHandler(fn EventHandler) {
	p.onEvent = fn
}

func (p *TradeBookPool) SetNotFoundHandler(fn func(ctx context.Context, ticker string)) {
	p.onNotFound = fn
}

func (p *TradeBookPool) emit(ev WorkerEvent) {
	if p.onEvent == nil {
		return
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now()
	}
	p.onEvent(ev)
}

func (p *TradeBookPool) Run(ctx context.Context, jobs []domain.CaptureJob) (BroksumRunStats, error) {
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
		dispatched  atomic.Int64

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
	resultCh := make(chan storage.TradeBookResult, p.batchSize*2)
	writerDone := make(chan struct{})

	go func() {
		defer close(writerDone)
		batch := make([]storage.TradeBookResult, 0, p.batchSize)
		flush := func() {
			if len(batch) == 0 {
				return
			}
			flushStart := time.Now()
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
					Message:    fmt.Sprintf("trade_book items=%d levels=%d", len(batch), batchRows),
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
					p.processJob(ctx, runCtx, cancel, workerID, job, resultCh, &authAborted, &failed, &completed, &dispatched, totalJobs)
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

const (
	tradeBookBurstBeforeStepDown = 185
	tradeBookSustainedRPS        = 3.0
	tradeBookInitialCooldown     = 35 * time.Second
	tradeBookProbeStep           = 15 * time.Second
)

func (p *TradeBookPool) processJob(
	rootCtx context.Context,
	runCtx context.Context,
	cancel context.CancelFunc,
	workerID int,
	job domain.CaptureJob,
	resultCh chan<- storage.TradeBookResult,
	authAborted *atomic.Bool,
	failed *atomic.Int64,
	completed *atomic.Int64,
	dispatched *atomic.Int64,
	totalJobs int64,
) {
	dateStr := job.TradeDate.Format("2006-01-02")
	markFailed := func(errMsg string) {
		if p.logs != nil {
			mCtx, mCancel := context.WithTimeout(context.WithoutCancel(rootCtx), 10*time.Second)
			_ = p.logs.MarkFailed(mCtx, job.TradeDate, job.Ticker, domain.DataTypeTradeBook, errMsg)
			mCancel()
		}
		failed.Add(1)
	}

	maxSoftRetries := p.maxRetries
	if maxSoftRetries < 5 {
		maxSoftRetries = 5
	}

	var token string
	refreshAttempted := false
	attempt := 0

	for {
		if runCtx.Err() != nil {
			return
		}
		if token == "" {
			if p.tokens == nil {
				p.emit(WorkerEvent{WorkerID: workerID, Kind: "auth_abort", Ticker: job.Ticker, TradeDate: dateStr, DoneCount: completed.Load(), TotalCount: totalJobs, Message: "missing token provider"})
				authAborted.Store(true)
				cancel()
				return
			}
			t, err := p.tokens.GetToken(runCtx)
			if err != nil {
				if errors.Is(err, domain.ErrUnauthorized) {
					p.emit(WorkerEvent{WorkerID: workerID, Kind: "auth_abort", Ticker: job.Ticker, TradeDate: dateStr, DoneCount: completed.Load(), TotalCount: totalJobs, Message: err.Error()})
					authAborted.Store(true)
					cancel()
					return
				}
				if runCtx.Err() != nil {
					return
				}
				doneCnt := completed.Add(1)
				markFailed(err.Error())
				p.emit(WorkerEvent{WorkerID: workerID, Kind: "failed", Ticker: job.Ticker, TradeDate: dateStr, Attempt: attempt, MaxRetries: p.maxRetries, DoneCount: doneCnt, TotalCount: totalJobs, Message: err.Error()})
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

		isProbe, err := p.pacer.WaitProbe(runCtx)
		if err != nil {
			return
		}

		// Proactively step down to ~180 req/min before Stockbit's ~200-req Trade Book wall on large runs.
		if totalJobs > tradeBookBurstBeforeStepDown && dispatched.Add(1) == tradeBookBurstBeforeStepDown {
			p.pacer.StepDownRate(tradeBookSustainedRPS)
		}

		attemptStart := time.Now()
		attempt++
		raw, err := p.fetcher.FetchTradeBook(runCtx, token, job)
		if err == nil {
			rows, normErr := normalizer.NormalizeTradeBook(raw, normalizer.TradeBookOptions{
				FallbackTradeDate: job.TradeDate,
				FallbackTicker:    job.Ticker,
			})
			if normErr == nil {
				if isProbe {
					p.pacer.ReleaseProbe(true)
				}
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
				resultCh <- storage.TradeBookResult{
					Job:          job,
					Rows:         rows,
					AttemptCount: attempt,
				}
				return
			}
			err = normErr
		}

		if runCtx.Err() != nil {
			if isProbe {
				p.pacer.ReleaseProbe(false)
			}
			return
		}

		if errors.Is(err, domain.ErrUnauthorized) {
			if isProbe {
				p.pacer.ReleaseProbe(false)
			}
			if refreshAttempted || rootCtx.Err() != nil {
				p.emit(WorkerEvent{WorkerID: workerID, Kind: "auth_abort", Ticker: job.Ticker, TradeDate: dateStr, DoneCount: completed.Load(), TotalCount: totalJobs, Message: err.Error()})
				authAborted.Store(true)
				cancel()
				return
			}
			refreshAttempted = true
			rCtx, rCancel := context.WithTimeout(context.WithoutCancel(rootCtx), 15*time.Second)
			newTok, rErr := p.tokens.TryRefresh(rCtx)
			rCancel()
			if rErr != nil {
				p.emit(WorkerEvent{WorkerID: workerID, Kind: "auth_abort", Ticker: job.Ticker, TradeDate: dateStr, DoneCount: completed.Load(), TotalCount: totalJobs, Message: rErr.Error()})
				authAborted.Store(true)
				cancel()
				return
			}
			token = newTok
			attempt--
			continue
		}

		if errors.Is(err, domain.ErrRateLimited) {
			p.pacer.StepDownRate(tradeBookSustainedRPS)
			delay, wasInFlight := p.pacer.TriggerSoftCooldown(attemptStart, tradeBookInitialCooldown, tradeBookProbeStep)
			if wasInFlight {
				attempt--
			}
			if attempt <= maxSoftRetries {
				p.emit(WorkerEvent{
					WorkerID:   workerID,
					Kind:       "cooldown",
					Ticker:     job.Ticker,
					TradeDate:  dateStr,
					Attempt:    attempt,
					MaxRetries: maxSoftRetries,
					Cooldown:   delay,
					Duration:   time.Since(attemptStart),
					DoneCount:  completed.Load(),
					TotalCount: totalJobs,
					Message:    err.Error(),
				})
				continue
			}
		}

		if isProbe {
			p.pacer.ReleaseProbe(false)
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
