package worker

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	_ "time/tzdata"

	"stockbit-capture/internal/adapter/stockbit"
	"stockbit-capture/internal/config"
	"stockbit-capture/internal/domain"
	"stockbit-capture/internal/normalizer"
	"stockbit-capture/internal/storage"
)

type DoneDetailStore interface {
	UpsertTrades(ctx context.Context, rows []domain.DoneDetail) error
	SaveBatch(ctx context.Context, items []storage.DoneDetailResult) error
}

type DoneDetailOptions struct {
	Tickers     []string
	TradeDate   *time.Time
	Mock        bool
	ResumeMinTN string
	ResumeMaxTN string
}

type DoneDetailRunStats struct {
	TotalTickers     int
	Succeeded        int64
	ZeroTrade        int64
	Failed           int64
	RowsWritten      int64
	PagesFetched     int64
	AbortedDueToAuth bool
}

type DoneDetailRunner struct {
	provider   stockbit.DoneDetailProvider
	tokens     config.TokenProvider
	store      DoneDetailStore
	logs       BroksumLogMarker
	pacer      *Pacer
	workers    int
	maxRetries int
	limit      int
	sort       string
	orderBy    string
	wibLoc     *time.Location
	onEvent    EventHandler
}

func NewDoneDetailRunner(
	provider stockbit.DoneDetailProvider,
	tokens config.TokenProvider,
	store DoneDetailStore,
	logs BroksumLogMarker,
	pacer *Pacer,
	cfg *config.Config,
) *DoneDetailRunner {
	workers := 7
	maxRetries := 3
	limit := 100
	sortDir := "DESC"
	orderBy := "RUNNING_TRADE_ORDER_BY_TIME"
	if cfg != nil {
		if cfg.Workers > 0 {
			workers = cfg.Workers
		}
		if cfg.MaxRetries >= 0 {
			maxRetries = cfg.MaxRetries
		}
		if cfg.DoneDetailLimit > 0 {
			limit = cfg.DoneDetailLimit
		}
		if cfg.DoneDetailSort != "" {
			sortDir = cfg.DoneDetailSort
		}
		if cfg.DoneDetailOrderBy != "" {
			orderBy = cfg.DoneDetailOrderBy
		}
	}
	if pacer == nil {
		pacer = NewPacer(2.5, 150, 450)
	}
	loc, err := time.LoadLocation("Asia/Jakarta")
	if err != nil {
		loc = time.FixedZone("WIB", 7*3600)
	}
	return &DoneDetailRunner{
		provider:   provider,
		tokens:     tokens,
		store:      store,
		logs:       logs,
		pacer:      pacer,
		workers:    workers,
		maxRetries: maxRetries,
		limit:      limit,
		sort:       sortDir,
		orderBy:    orderBy,
		wibLoc:     loc,
	}
}

func (r *DoneDetailRunner) SetEventHandler(fn EventHandler) {
	r.onEvent = fn
}

func (r *DoneDetailRunner) emit(ev WorkerEvent) {
	if r.onEvent == nil {
		return
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now()
	}
	r.onEvent(ev)
}

func (r *DoneDetailRunner) Run(ctx context.Context, opts DoneDetailOptions) (DoneDetailRunStats, error) {
	stats := DoneDetailRunStats{TotalTickers: len(opts.Tickers)}
	if len(opts.Tickers) == 0 {
		return stats, fmt.Errorf("no tickers provided for done-detail capture")
	}

	pageLimit := r.limit
	if pageLimit <= 0 {
		pageLimit = 100
	}
	if pageLimit > 100 {
		pageLimit = 100
	}

	fallbackDate := time.Now().In(r.wibLoc)
	if opts.TradeDate != nil && !opts.TradeDate.IsZero() {
		fallbackDate = *opts.TradeDate
	}
	fallbackDate = time.Date(fallbackDate.Year(), fallbackDate.Month(), fallbackDate.Day(), 0, 0, 0, 0, time.UTC)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		succeeded   atomic.Int64
		zeroTrade   atomic.Int64
		failed      atomic.Int64
		rowsWritten atomic.Int64
		pages       atomic.Int64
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
				r.processTicker(
					ctx, runCtx, cancel, workerID, tkr,
					opts.TradeDate, fallbackDate, pageLimit, opts.Mock,
					opts.ResumeMinTN, opts.ResumeMaxTN,
					&succeeded, &zeroTrade, &failed, &rowsWritten, &pages, &completed, &authAborted, totalTickers,
				)
			}
		}()
	}
	wg.Wait()

	stats.Succeeded = succeeded.Load()
	stats.ZeroTrade = zeroTrade.Load()
	stats.Failed = failed.Load()
	stats.RowsWritten = rowsWritten.Load()
	stats.PagesFetched = pages.Load()
	stats.AbortedDueToAuth = authAborted.Load()

	if stats.AbortedDueToAuth {
		return stats, domain.ErrUnauthorized
	}
	if ctx.Err() != nil {
		return stats, ctx.Err()
	}
	return stats, nil
}

func (r *DoneDetailRunner) processTicker(
	rootCtx context.Context,
	runCtx context.Context,
	cancel context.CancelFunc,
	workerID int,
	ticker string,
	tradeDatePtr *time.Time,
	fallbackDate time.Time,
	pageLimit int,
	mock bool,
	resumeMinTN, resumeMaxTN string,
	succeeded, zeroTrade, failed, rowsWritten, pages, completed *atomic.Int64,
	authAborted *atomic.Bool,
	totalTickers int64,
) {
	dateStr := fallbackDate.Format("2006-01-02")
	markFailed := func(errMsg string) {
		if r.logs != nil {
			mCtx, mCancel := context.WithTimeout(context.WithoutCancel(rootCtx), 10*time.Second)
			_ = r.logs.MarkFailed(mCtx, fallbackDate, ticker, domain.DataTypeDoneDetail, errMsg)
			mCancel()
		}
		failed.Add(1)
	}

	var token string
	if !mock {
		if r.tokens == nil {
			authAborted.Store(true)
			cancel()
			return
		}
		t, err := r.tokens.GetToken(runCtx)
		if err != nil {
			if errors.Is(err, domain.ErrUnauthorized) {
				r.emit(WorkerEvent{
					WorkerID:   workerID,
					Kind:       "auth_abort",
					Ticker:     ticker,
					TradeDate:  dateStr,
					DoneCount:  completed.Load(),
					TotalCount: totalTickers,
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
			r.emit(WorkerEvent{
				WorkerID:   workerID,
				Kind:       "failed",
				Ticker:     ticker,
				TradeDate:  dateStr,
				DoneCount:  doneCnt,
				TotalCount: totalTickers,
				Message:    err.Error(),
			})
			return
		}
		token = t
	}

	started := time.Now()
	cursor := ""
	resumeMinTN = strings.TrimSpace(resumeMinTN)
	resumeMaxTN = strings.TrimSpace(resumeMaxTN)
	nowWIB := time.Now().In(r.wibLoc)
	todayWIB := time.Date(nowWIB.Year(), nowWIB.Month(), nowWIB.Day(), 0, 0, 0, 0, time.UTC)
	isClosedDay := fallbackDate.Before(todayWIB)
	// On a closed historical day with prior partial progress, resume directly from oldest saved trade_number.
	if isClosedDay && resumeMinTN != "" {
		cursor = resumeMinTN
		resumeMinTN = ""
		resumeMaxTN = ""
	}
	var maxSavedTN int64
	hasMaxSavedTN := false
	if !isClosedDay && resumeMaxTN != "" {
		if parsed, parseErr := strconv.ParseInt(resumeMaxTN, 10, 64); parseErr == nil {
			maxSavedTN = parsed
			hasMaxSavedTN = true
		}
	}

	totalAttempts := 0
	totalRows := 0
	saveDate := fallbackDate
	hasSaveDate := false
	var pendingFlush []domain.DoneDetail
	seenKeys := make(map[string]struct{})

	flushPending := func() error {
		if len(pendingFlush) == 0 {
			return nil
		}
		fCtx, fCancel := context.WithTimeout(context.WithoutCancel(rootCtx), 30*time.Second)
		err := r.store.UpsertTrades(fCtx, pendingFlush)
		fCancel()
		if err != nil {
			return err
		}
		pendingFlush = pendingFlush[:0]
		return nil
	}

	for page := 1; ; page++ {
		if runCtx.Err() != nil {
			_ = flushPending()
			return
		}

		pageRows, nextCursor, attempts, authErr, err := r.fetchPageWithRetry(
			rootCtx, runCtx, cancel, workerID, ticker, dateStr,
			tradeDatePtr, fallbackDate, cursor, pageLimit, mock, &token, completed, totalTickers,
		)
		totalAttempts += attempts
		if authErr {
			_ = flushPending()
			authAborted.Store(true)
			cancel()
			return
		}
		if err != nil {
			_ = flushPending()
			if runCtx.Err() != nil {
				return
			}
			doneCnt := completed.Add(1)
			markFailed(err.Error())
			r.emit(WorkerEvent{
				WorkerID:   workerID,
				Kind:       "failed",
				Ticker:     ticker,
				TradeDate:  dateStr,
				Attempt:    totalAttempts,
				MaxRetries: r.maxRetries,
				Duration:   time.Since(started),
				DoneCount:  doneCnt,
				TotalCount: totalTickers,
				Message:    err.Error(),
			})
			return
		}
		pages.Add(1)

		newOnPage := 0
		for _, row := range pageRows {
			if !hasSaveDate {
				saveDate = row.TradeDate
				hasSaveDate = true
			}
			key := row.TradeDate.Format("2006-01-02") + "|" + row.TradeNumber
			if _, dup := seenKeys[key]; dup {
				continue
			}
			seenKeys[key] = struct{}{}
			pendingFlush = append(pendingFlush, row)
			newOnPage++
			totalRows++
		}

		r.emit(WorkerEvent{
			WorkerID:   workerID,
			Kind:       "fetch",
			Ticker:     ticker,
			TradeDate:  dateStr,
			Attempt:    page,
			MaxRetries: r.maxRetries,
			Rows:       totalRows,
			DoneCount:  completed.Load(),
			TotalCount: totalTickers,
			Message:    fmt.Sprintf("page %d (%d rows)", page, totalRows),
		})

		if len(pendingFlush) >= 400 || page%5 == 0 {
			if fErr := flushPending(); fErr != nil {
				doneCnt := completed.Add(1)
				markFailed(fmt.Sprintf("flush done_details: %v", fErr))
				r.emit(WorkerEvent{
					WorkerID:   workerID,
					Kind:       "failed",
					Ticker:     ticker,
					TradeDate:  dateStr,
					Attempt:    totalAttempts,
					MaxRetries: r.maxRetries,
					Duration:   time.Since(started),
					DoneCount:  doneCnt,
					TotalCount: totalTickers,
					Message:    fErr.Error(),
				})
				return
			}
		}

		if len(pageRows) == 0 || newOnPage == 0 || len(pageRows) < pageLimit || nextCursor == "" || nextCursor == cursor {
			break
		}
		if hasMaxSavedTN {
			if curTN, curErr := strconv.ParseInt(nextCursor, 10, 64); curErr == nil && curTN <= maxSavedTN {
				// Finished catching up intraday top trades down to previously stored MAX(trade_number).
				if resumeMinTN != "" && resumeMinTN != nextCursor {
					hasMaxSavedTN = false
					cursor = resumeMinTN
					resumeMinTN = ""
					continue
				}
				break
			}
		}
		cursor = nextCursor
	}

	sCtx, sCancel := context.WithTimeout(context.WithoutCancel(rootCtx), 30*time.Second)
	err := r.store.SaveBatch(sCtx, []storage.DoneDetailResult{{
		TradeDate:    saveDate,
		Ticker:       ticker,
		Rows:         pendingFlush,
		AttemptCount: totalAttempts,
	}})
	sCancel()
	if err != nil {
		doneCnt := completed.Add(1)
		markFailed(fmt.Sprintf("save done_details: %v", err))
		r.emit(WorkerEvent{
			WorkerID:   workerID,
			Kind:       "failed",
			Ticker:     ticker,
			TradeDate:  dateStr,
			Attempt:    totalAttempts,
			MaxRetries: r.maxRetries,
			Duration:   time.Since(started),
			DoneCount:  doneCnt,
			TotalCount: totalTickers,
			Message:    err.Error(),
		})
		return
	}

	doneCnt := completed.Add(1)
	succeeded.Add(1)
	rowsWritten.Add(int64(totalRows))
	if hasSaveDate {
		dateStr = saveDate.Format("2006-01-02")
	}
	kind := "done"
	if totalRows == 0 {
		zeroTrade.Add(1)
		kind = "zero"
	}
	r.emit(WorkerEvent{
		WorkerID:   workerID,
		Kind:       kind,
		Ticker:     ticker,
		TradeDate:  dateStr,
		Attempt:    totalAttempts,
		MaxRetries: r.maxRetries,
		Rows:       totalRows,
		Duration:   time.Since(started),
		DoneCount:  doneCnt,
		TotalCount: totalTickers,
	})
}

func (r *DoneDetailRunner) fetchPageWithRetry(
	rootCtx context.Context,
	runCtx context.Context,
	cancel context.CancelFunc,
	workerID int,
	ticker string,
	dateStr string,
	tradeDatePtr *time.Time,
	fallbackDate time.Time,
	cursor string,
	limit int,
	mock bool,
	token *string,
	completed *atomic.Int64,
	totalTickers int64,
) ([]domain.DoneDetail, string, int, bool, error) {
	refreshAttempted := false
	attempt := 0

	for {
		if runCtx.Err() != nil {
			return nil, "", attempt, false, runCtx.Err()
		}

		r.emit(WorkerEvent{
			WorkerID:   workerID,
			Kind:       "fetch",
			Ticker:     ticker,
			TradeDate:  dateStr,
			Attempt:    attempt + 1,
			MaxRetries: r.maxRetries,
			DoneCount:  completed.Load(),
			TotalCount: totalTickers,
		})

		if !mock {
			if err := r.pacer.Wait(runCtx); err != nil {
				return nil, "", attempt, false, err
			}
		}

		attemptStart := time.Now()
		attempt++
		raw, err := r.provider.FetchDoneDetail(runCtx, *token, stockbit.DoneDetailRequest{
			Ticker:      ticker,
			TradeDate:   tradeDatePtr,
			TradeNumber: cursor,
			Limit:       limit,
			Sort:        r.sort,
			OrderBy:     r.orderBy,
		})
		if err == nil {
			rows, nextCursor, normErr := normalizer.NormalizeDoneDetail(raw, normalizer.DoneDetailOptions{
				FallbackTradeDate: fallbackDate,
				FallbackTicker:    ticker,
			})
			if normErr == nil {
				return rows, nextCursor, attempt, false, nil
			}
			err = normErr
		}

		if runCtx.Err() != nil {
			return nil, "", attempt, false, runCtx.Err()
		}

		if !mock && errors.Is(err, domain.ErrUnauthorized) {
			if refreshAttempted || rootCtx.Err() != nil || r.tokens == nil {
				r.emit(WorkerEvent{
					WorkerID:   workerID,
					Kind:       "auth_abort",
					Ticker:     ticker,
					TradeDate:  dateStr,
					DoneCount:  completed.Load(),
					TotalCount: totalTickers,
					Message:    err.Error(),
				})
				cancel()
				return nil, "", attempt, true, err
			}
			refreshAttempted = true
			rCtx, rCancel := context.WithTimeout(context.WithoutCancel(rootCtx), 15*time.Second)
			newTok, rErr := r.tokens.TryRefresh(rCtx)
			rCancel()
			if rErr != nil {
				r.emit(WorkerEvent{
					WorkerID:   workerID,
					Kind:       "auth_abort",
					Ticker:     ticker,
					TradeDate:  dateStr,
					DoneCount:  completed.Load(),
					TotalCount: totalTickers,
					Message:    rErr.Error(),
				})
				cancel()
				return nil, "", attempt, true, rErr
			}
			*token = newTok
			attempt--
			continue
		}

		if errors.Is(err, domain.ErrRateLimited) && attempt <= r.maxRetries {
			delay := r.pacer.RateLimitDelay(attempt)
			r.pacer.TriggerCooldown(delay)
			r.emit(WorkerEvent{
				WorkerID:   workerID,
				Kind:       "cooldown",
				Ticker:     ticker,
				TradeDate:  dateStr,
				Attempt:    attempt,
				MaxRetries: r.maxRetries,
				Cooldown:   delay,
				Duration:   time.Since(attemptStart),
				DoneCount:  completed.Load(),
				TotalCount: totalTickers,
				Message:    err.Error(),
			})
			if bErr := sleepContext(runCtx, delay); bErr != nil {
				return nil, "", attempt, false, bErr
			}
			continue
		}

		if isRetryableErr(err) && attempt <= r.maxRetries {
			r.emit(WorkerEvent{
				WorkerID:   workerID,
				Kind:       "retry",
				Ticker:     ticker,
				TradeDate:  dateStr,
				Attempt:    attempt,
				MaxRetries: r.maxRetries,
				Duration:   time.Since(attemptStart),
				DoneCount:  completed.Load(),
				TotalCount: totalTickers,
				Message:    err.Error(),
			})
			if bErr := r.pacer.Backoff(runCtx, attempt); bErr != nil {
				return nil, "", attempt, false, bErr
			}
			continue
		}

		return nil, "", attempt, false, err
	}
}
