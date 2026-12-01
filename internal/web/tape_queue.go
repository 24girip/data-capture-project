package web

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	_ "time/tzdata"

	"github.com/jackc/pgx/v5/pgxpool"

	"stockbit-capture/internal/adapter/stockbit"
	"stockbit-capture/internal/config"
	"stockbit-capture/internal/domain"
	"stockbit-capture/internal/storage"
	"stockbit-capture/internal/worker"
)

type TapeJobStatus struct {
	Key          string
	Ticker       string
	TradeDate    string
	Status       string // IDLE | QUEUED | RUNNING | DONE | FAILED
	QueuePos     int
	PagesFetched int
	RowsFetched  int
	CooldownMsg  string
	Error        string
	UpdatedAt    time.Time
}

type TapeLoader interface {
	Enqueue(tradeDate, ticker string) (TapeJobStatus, error)
	Status(tradeDate, ticker string) TapeJobStatus
}

type tapeJobRequest struct {
	Key       string
	Ticker    string
	TradeDate time.Time
	DateStr   string
}

type tapeRunFunc func(ctx context.Context, req tapeJobRequest, pacer *worker.Pacer, onEvent worker.EventHandler) (int64, error)

// TapeQueue serializes on-demand single-ticker Running Trade captures through a
// single FIFO goroutine and one persistent worker.Pacer (~42s soft cooldown).
type TapeQueue struct {
	rootCtx context.Context
	pacer   *worker.Pacer
	runFn   tapeRunFunc

	mu      sync.Mutex
	notify  chan struct{}
	queue   []tapeJobRequest
	active  *TapeJobStatus
	history map[string]TapeJobStatus
}

func NewTapeQueue(rootCtx context.Context, cfg *config.Config, pool *pgxpool.Pool, tokens config.TokenProvider) *TapeQueue {
	if rootCtx == nil {
		rootCtx = context.Background()
	}
	rps := 6.0
	jitterMin := 30
	jitterMax := 100
	ddCooldown := 42
	if cfg != nil {
		if cfg.RateLimitRPS > 0 {
			rps = cfg.RateLimitRPS
		}
		jitterMin = cfg.JitterMinMS
		jitterMax = cfg.JitterMaxMS
		if cfg.SoftThrottleCooldownSec > ddCooldown {
			ddCooldown = cfg.SoftThrottleCooldownSec
		}
	}
	pacer := worker.NewPacer(rps, jitterMin, jitterMax)
	pacer.SetSoftCooldown(time.Duration(ddCooldown) * time.Second)

	runFn := func(ctx context.Context, req tapeJobRequest, sharedPacer *worker.Pacer, onEvent worker.EventHandler) (int64, error) {
		ddRepo := storage.NewDoneDetailRepo(pool)
		logRepo := storage.NewLogRepo(pool)

		var opts worker.DoneDetailOptions
		dt := req.TradeDate
		opts.Tickers = []string{req.Ticker}
		opts.TradeDate = &dt

		if bounds, err := ddRepo.GetTradeNumberBounds(ctx, req.Ticker, req.DateStr); err == nil && bounds.RowCount > 0 {
			st, stErr := ddRepo.GetTapeCaptureState(ctx, req.Ticker, req.DateStr)
			if stErr == nil && st.LogStatus != domain.StatusDone {
				opts.ResumeMinTN = bounds.MinTradeNumber
				opts.ResumeMaxTN = bounds.MaxTradeNumber
			} else if bounds.MaxTradeNumber != "" {
				opts.ResumeMaxTN = bounds.MaxTradeNumber
			}
		}

		cfgCopy := *cfg
		cfgCopy.Workers = 1
		client := stockbit.NewClient(&cfgCopy, nil)
		runner := worker.NewDoneDetailRunner(client, tokens, ddRepo, logRepo, sharedPacer, &cfgCopy)
		runner.SetEventHandler(onEvent)

		stats, err := runner.Run(ctx, opts)
		if err != nil {
			return stats.RowsWritten, err
		}
		if stats.Failed > 0 {
			return stats.RowsWritten, fmt.Errorf("running-trade capture failed for %s on %s", req.Ticker, req.DateStr)
		}
		return stats.RowsWritten, nil
	}

	return newTapeQueueWithRunner(rootCtx, pacer, runFn)
}

func newTapeQueueWithRunner(rootCtx context.Context, pacer *worker.Pacer, runFn tapeRunFunc) *TapeQueue {
	if rootCtx == nil {
		rootCtx = context.Background()
	}
	q := &TapeQueue{
		rootCtx: rootCtx,
		pacer:   pacer,
		runFn:   runFn,
		notify:  make(chan struct{}, 1),
		history: make(map[string]TapeJobStatus),
	}
	go q.loop()
	return q
}

func tapeJobKey(tradeDate, ticker string) string {
	return strings.TrimSpace(tradeDate) + "|" + strings.ToUpper(strings.TrimSpace(ticker))
}

func (q *TapeQueue) Enqueue(tradeDate, ticker string) (TapeJobStatus, error) {
	tkr := strings.ToUpper(strings.TrimSpace(ticker))
	tdStr := strings.TrimSpace(tradeDate)
	if tkr == "" {
		return TapeJobStatus{}, fmt.Errorf("ticker cannot be empty")
	}
	dt, err := time.Parse("2006-01-02", tdStr)
	if err != nil {
		return TapeJobStatus{}, fmt.Errorf("invalid trade_date %q: %w", tradeDate, err)
	}
	dt = time.Date(dt.Year(), dt.Month(), dt.Day(), 0, 0, 0, 0, time.UTC)
	key := tapeJobKey(tdStr, tkr)

	q.mu.Lock()
	if q.active != nil && q.active.Key == key {
		cp := *q.active
		q.mu.Unlock()
		return cp, nil
	}
	for i, pending := range q.queue {
		if pending.Key == key {
			st := TapeJobStatus{
				Key:       key,
				Ticker:    tkr,
				TradeDate: tdStr,
				Status:    "QUEUED",
				QueuePos:  i + 1,
				UpdatedAt: time.Now(),
			}
			q.mu.Unlock()
			return st, nil
		}
	}

	q.queue = append(q.queue, tapeJobRequest{
		Key:       key,
		Ticker:    tkr,
		TradeDate: dt,
		DateStr:   tdStr,
	})
	pos := len(q.queue)
	st := TapeJobStatus{
		Key:       key,
		Ticker:    tkr,
		TradeDate: tdStr,
		Status:    "QUEUED",
		QueuePos:  pos,
		UpdatedAt: time.Now(),
	}
	q.history[key] = st
	q.mu.Unlock()

	select {
	case q.notify <- struct{}{}:
	default:
	}
	return st, nil
}

func (q *TapeQueue) Status(tradeDate, ticker string) TapeJobStatus {
	key := tapeJobKey(tradeDate, ticker)
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.active != nil && q.active.Key == key {
		return *q.active
	}
	for i, pending := range q.queue {
		if pending.Key == key {
			return TapeJobStatus{
				Key:       key,
				Ticker:    pending.Ticker,
				TradeDate: pending.DateStr,
				Status:    "QUEUED",
				QueuePos:  i + 1,
				UpdatedAt: time.Now(),
			}
		}
	}
	if st, ok := q.history[key]; ok {
		return st
	}
	return TapeJobStatus{
		Key:       key,
		Ticker:    strings.ToUpper(strings.TrimSpace(ticker)),
		TradeDate: strings.TrimSpace(tradeDate),
		Status:    "IDLE",
	}
}

func (q *TapeQueue) loop() {
	for {
		q.mu.Lock()
		if len(q.queue) == 0 {
			q.mu.Unlock()
			select {
			case <-q.rootCtx.Done():
				return
			case <-q.notify:
				continue
			}
		}
		req := q.queue[0]
		q.queue = q.queue[1:]
		now := time.Now()
		q.active = &TapeJobStatus{
			Key:       req.Key,
			Ticker:    req.Ticker,
			TradeDate: req.DateStr,
			Status:    "RUNNING",
			UpdatedAt: now,
		}
		q.mu.Unlock()

		var lastErrMsg string
		rows, err := q.runFn(q.rootCtx, req, q.pacer, func(ev worker.WorkerEvent) {
			q.mu.Lock()
			defer q.mu.Unlock()
			if q.active == nil || q.active.Key != req.Key {
				return
			}
			q.active.UpdatedAt = time.Now()
			switch ev.Kind {
			case "fetch":
				q.active.CooldownMsg = ""
				if ev.Attempt > q.active.PagesFetched && strings.HasPrefix(ev.Message, "page ") {
					q.active.PagesFetched = ev.Attempt
				}
				if ev.Rows > q.active.RowsFetched {
					q.active.RowsFetched = ev.Rows
				}
			case "cooldown":
				q.active.CooldownMsg = fmt.Sprintf("rate-limit cooldown %s (%s)", ev.Cooldown.Round(time.Second), ev.Message)
			case "failed", "auth_abort":
				if ev.Message != "" {
					lastErrMsg = ev.Message
				}
			case "done", "zero":
				q.active.CooldownMsg = ""
				q.active.RowsFetched = ev.Rows
			}
		})

		q.mu.Lock()
		final := *q.active
		final.UpdatedAt = time.Now()
		final.CooldownMsg = ""
		if err != nil {
			final.Status = "FAILED"
			if lastErrMsg != "" && !errors.Is(err, domain.ErrUnauthorized) {
				final.Error = lastErrMsg
			} else {
				final.Error = err.Error()
			}
		} else {
			final.Status = "DONE"
			if int(rows) > final.RowsFetched {
				final.RowsFetched = int(rows)
			}
		}
		q.history[req.Key] = final
		q.active = nil
		q.mu.Unlock()
	}
}
