package web

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"stockbit-capture/internal/adapter/stockbit"
	"stockbit-capture/internal/config"
	"stockbit-capture/internal/domain"
	"stockbit-capture/internal/planner"
	"stockbit-capture/internal/storage"
	"stockbit-capture/internal/worker"
)

type CommandRequest struct {
	Action            string
	Mode              string
	From              string
	To                string
	Date              string
	Tickers           string
	AllTickers        bool
	RecheckZero       bool
	IgnoreMarketHours bool
	Mock              bool
	IntervalSec       int
	Workers           int
}

type WorkerLiveStatus struct {
	WorkerID       int
	State          string // IDLE | FETCHING | COOLDOWN | DONE | FAILED
	Ticker         string
	TradeDate      string
	Attempt        int
	Done           int64
	Zero           int64
	Failed         int64
	Retries        int64
	Rows           int64
	LastDurationMS int64
	LastMessage    string
}

type CommandRunRecord struct {
	ID            int64
	Action        string
	CommandLine   string
	Status        string // RUNNING | COMPLETED | FAILED | CANCELED
	StartedAt     time.Time
	EndedAt       *time.Time
	Duration      string
	TotalJobs     int64
	CompletedJobs int64
	Succeeded     int64
	ZeroTrade     int64
	Failed        int64
	RowsWritten   int64
	Summary       string
	Error         string
}

type CommandSnapshot struct {
	Active  *CommandRunRecord
	Workers []WorkerLiveStatus
	Logs    []string
	History []CommandRunRecord
	Notice  string
	IsError bool
}

type CommandExecutor interface {
	Start(req CommandRequest) error
	Cancel() error
	Snapshot() CommandSnapshot
}

type CommandManager struct {
	rootCtx context.Context
	cfg     *config.Config
	pool    *pgxpool.Pool
	tokens  config.TokenProvider

	mu      sync.Mutex
	nextID  int64
	active  *CommandRunRecord
	cancel  context.CancelFunc
	workers map[int]*WorkerLiveStatus
	logs    []string
	history []CommandRunRecord
}

func NewCommandManager(rootCtx context.Context, cfg *config.Config, pool *pgxpool.Pool, tokens config.TokenProvider) *CommandManager {
	if rootCtx == nil {
		rootCtx = context.Background()
	}
	return &CommandManager{
		rootCtx: rootCtx,
		cfg:     cfg,
		pool:    pool,
		tokens:  tokens,
		workers: make(map[int]*WorkerLiveStatus),
	}
}

func (m *CommandManager) Start(req CommandRequest) error {
	action := strings.TrimSpace(req.Action)
	workers := m.cfg.Workers
	if req.Workers > 0 {
		workers = req.Workers
	}
	if workers < 1 {
		workers = 1
	}

	var (
		fromDate time.Time
		toDate   time.Time
		err      error
	)
	cmdLine := ""

	switch action {
	case "broksum-daily":
		if req.Date != "" {
			if _, err = time.Parse("2006-01-02", req.Date); err != nil {
				return fmt.Errorf("invalid date %q (expected YYYY-MM-DD)", req.Date)
			}
		}
		cmdLine = fmt.Sprintf("stockbit-capture broksum daily --workers %d", workers)
		if req.Date != "" {
			cmdLine += " --date " + req.Date
		}
		if req.Tickers != "" {
			cmdLine += " --tickers " + strings.ToUpper(req.Tickers)
		}
		if req.RecheckZero {
			cmdLine += " --recheck-zero"
		}
	case "broksum-backfill":
		fromDate, err = time.Parse("2006-01-02", req.From)
		if err != nil {
			return fmt.Errorf("invalid --from date %q (expected YYYY-MM-DD)", req.From)
		}
		toDate, err = time.Parse("2006-01-02", req.To)
		if err != nil {
			return fmt.Errorf("invalid --to date %q (expected YYYY-MM-DD)", req.To)
		}
		if fromDate.After(toDate) {
			return fmt.Errorf("from date %s cannot be after to date %s", req.From, req.To)
		}
		mode := strings.ToLower(strings.TrimSpace(req.Mode))
		if mode == "" || mode == "auto" {
			if strings.TrimSpace(req.Tickers) != "" {
				mode = "ticker"
			} else {
				mode = "broker"
			}
		}
		if mode != "broker" && mode != "ticker" {
			return fmt.Errorf("invalid backfill mode %q (expected auto, broker, or ticker)", req.Mode)
		}
		req.Mode = mode
		cmdLine = fmt.Sprintf("stockbit-capture broksum backfill --from %s --to %s --mode %s --workers %d", req.From, req.To, mode, workers)
		if req.Tickers != "" {
			cmdLine += " --tickers " + strings.ToUpper(req.Tickers)
		}
		if req.RecheckZero {
			cmdLine += " --recheck-zero"
		}
	case "broksum-retry":
		if req.Date != "" {
			if _, err = time.Parse("2006-01-02", req.Date); err != nil {
				return fmt.Errorf("invalid date %q (expected YYYY-MM-DD)", req.Date)
			}
		}
		cmdLine = fmt.Sprintf("stockbit-capture broksum retry --workers %d", workers)
		if req.Date != "" {
			cmdLine += " --date " + req.Date
		}
	case "orderbook-capture":
		if !req.AllTickers && strings.TrimSpace(req.Tickers) == "" {
			return fmt.Errorf("specify tickers (e.g. BUMI,BBCA) or enable All Active Tickers")
		}
		cmdLine = "stockbit-capture orderbook capture"
		if req.AllTickers {
			cmdLine += " --all"
		} else {
			cmdLine += " --tickers " + strings.ToUpper(strings.TrimSpace(req.Tickers))
		}
		if req.IntervalSec > 0 {
			cmdLine += fmt.Sprintf(" --interval %ds", req.IntervalSec)
		}
		if req.IgnoreMarketHours {
			cmdLine += " --ignore-market-hours"
		}
		if req.Mock {
			cmdLine += " --mock"
		}
	case "migrate":
		cmdLine = "stockbit-capture migrate"
		workers = 0
	default:
		return fmt.Errorf("unsupported command action %q", action)
	}

	m.mu.Lock()
	if m.active != nil && m.active.Status == "RUNNING" {
		m.mu.Unlock()
		return fmt.Errorf("command #%d (%s) is already running; wait or cancel it first", m.active.ID, m.active.Action)
	}

	m.nextID++
	runID := m.nextID
	ctx, cancel := context.WithCancel(m.rootCtx)
	rec := &CommandRunRecord{
		ID:          runID,
		Action:      action,
		CommandLine: cmdLine,
		Status:      "RUNNING",
		StartedAt:   time.Now(),
	}
	m.active = rec
	m.cancel = cancel
	m.workers = make(map[int]*WorkerLiveStatus, workers)
	for i := 1; i <= workers; i++ {
		m.workers[i] = &WorkerLiveStatus{WorkerID: i, State: "IDLE"}
	}
	m.logs = []string{fmt.Sprintf("[%s] started: %s", rec.StartedAt.Format("15:04:05"), cmdLine)}
	m.mu.Unlock()

	go m.execute(ctx, runID, req, fromDate, toDate, workers)
	return nil
}

func (m *CommandManager) Cancel() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active == nil || m.active.Status != "RUNNING" || m.cancel == nil {
		return fmt.Errorf("no command is currently running")
	}
	m.appendLogLocked(fmt.Sprintf("[%s] cancellation requested by web user...", time.Now().Format("15:04:05")))
	m.cancel()
	return nil
}

func (m *CommandManager) Snapshot() CommandSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()

	snap := CommandSnapshot{
		Logs:    append([]string(nil), m.logs...),
		History: append([]CommandRunRecord(nil), m.history...),
	}
	if m.active != nil {
		cp := *m.active
		cp.Duration = formatRunDuration(cp.StartedAt, cp.EndedAt)
		snap.Active = &cp
	}
	if len(m.workers) > 0 {
		ids := make([]int, 0, len(m.workers))
		for id := range m.workers {
			ids = append(ids, id)
		}
		sort.Ints(ids)
		snap.Workers = make([]WorkerLiveStatus, 0, len(ids))
		for _, id := range ids {
			ws := *m.workers[id]
			snap.Workers = append(snap.Workers, ws)
		}
	}
	return snap
}

func (m *CommandManager) execute(ctx context.Context, runID int64, req CommandRequest, fromDate, toDate time.Time, workers int) {
	cfgCopy := *m.cfg
	if workers > 0 {
		cfgCopy.Workers = workers
	}

	var (
		summary string
		runErr  error
	)

	switch req.Action {
	case "migrate":
		runErr = storage.Migrate(ctx, m.pool)
		if runErr == nil {
			summary = "migrations applied successfully"
		}
	case "broksum-daily":
		summary, runErr = m.runBroksum(ctx, runID, &cfgCopy, func(p *planner.Planner) ([]domain.CaptureJob, error) {
			return p.PlanBroksumDailyWithOptions(ctx, req.Date, planner.BroksumPlanOptions{
				RecheckZero: req.RecheckZero,
				Tickers:     planner.ParseTickersCSV(req.Tickers),
			})
		})
	case "broksum-backfill":
		if req.Mode == "broker" {
			summary, runErr = m.runBrokerBackfill(ctx, runID, &cfgCopy, fromDate, toDate, req)
		} else {
			summary, runErr = m.runBroksum(ctx, runID, &cfgCopy, func(p *planner.Planner) ([]domain.CaptureJob, error) {
				return p.PlanBroksumBackfillWithOptions(ctx, fromDate, toDate, planner.BroksumPlanOptions{
					RecheckZero: req.RecheckZero,
					Tickers:     planner.ParseTickersCSV(req.Tickers),
				})
			})
		}
	case "broksum-retry":
		summary, runErr = m.runBroksum(ctx, runID, &cfgCopy, func(p *planner.Planner) ([]domain.CaptureJob, error) {
			return p.PlanBroksumRetry(ctx, req.Date)
		})
	case "orderbook-capture":
		summary, runErr = m.runOrderBook(ctx, runID, &cfgCopy, req)
	}

	m.finishRun(runID, summary, runErr, ctx.Err() != nil)
}

func (m *CommandManager) runBroksum(
	ctx context.Context,
	runID int64,
	cfg *config.Config,
	planFn func(*planner.Planner) ([]domain.CaptureJob, error),
) (string, error) {
	tickerRepo := storage.NewTickerRepo(m.pool)
	logRepo := storage.NewLogRepo(m.pool)
	broksumRepo := storage.NewBroksumRepo(m.pool)

	p := planner.New(tickerRepo, logRepo, cfg.MarketHolidays)
	jobs, err := planFn(p)
	if err != nil {
		return "", err
	}
	m.setTotalJobs(runID, int64(len(jobs)))
	if len(jobs) == 0 {
		m.appendLog(fmt.Sprintf("[%s] no pending/failed broksum jobs matched", time.Now().Format("15:04:05")))
		return "no pending/failed jobs to execute", nil
	}
	m.appendLog(fmt.Sprintf("[%s] planned %d broksum jobs (workers=%d, cooldown=%ds)",
		time.Now().Format("15:04:05"), len(jobs), cfg.Workers, cfg.SoftThrottleCooldownSec))

	client := stockbit.NewClient(cfg, nil)
	pacer := worker.NewPacer(cfg.RateLimitRPS, cfg.JitterMinMS, cfg.JitterMaxMS)
	pacer.SetSoftCooldown(time.Duration(cfg.SoftThrottleCooldownSec) * time.Second)
	wp := worker.NewBroksumPool(client, m.tokens, broksumRepo, logRepo, pacer, cfg)
	wp.SetNotFoundHandler(func(nfCtx context.Context, ticker string) {
		if err := tickerRepo.SetActive(nfCtx, ticker, false); err == nil {
			m.appendLog(fmt.Sprintf("[%s] deactivated 404 ticker %s in master_tickers", time.Now().Format("15:04:05"), ticker))
		}
	})
	wp.SetEventHandler(func(ev worker.WorkerEvent) {
		m.handleWorkerEvent(runID, ev)
	})

	stats, runErr := wp.Run(ctx, jobs)
	m.applyBroksumStats(runID, stats)
	summary := fmt.Sprintf("total=%d succeeded=%d zero=%d failed=%d rows=%d auth_aborted=%v",
		stats.TotalJobs, stats.SucceededJobs, stats.ZeroTradeJobs, stats.FailedJobs, stats.RowsWritten, stats.AbortedDueToAuth)
	return summary, runErr
}

func (m *CommandManager) runBrokerBackfill(ctx context.Context, runID int64, cfg *config.Config, fromDate, toDate time.Time, req CommandRequest) (string, error) {
	tickerRepo := storage.NewTickerRepo(m.pool)
	logRepo := storage.NewLogRepo(m.pool)
	broksumRepo := storage.NewBroksumRepo(m.pool)

	subset := planner.ParseTickersCSV(req.Tickers)
	p := planner.New(tickerRepo, logRepo, cfg.MarketHolidays)
	days, err := p.PlanBrokerBackfillDays(ctx, fromDate, toDate, planner.BroksumPlanOptions{
		RecheckZero: req.RecheckZero,
		Tickers:     subset,
	})
	if err != nil {
		return "", err
	}
	if len(days) == 0 {
		m.appendLog(fmt.Sprintf("[%s] no pending trading days to backfill", time.Now().Format("15:04:05")))
		return "no pending trading days", nil
	}
	knownTickers, err := tickerRepo.ListAllCodes(ctx)
	if err != nil {
		return "", err
	}

	m.appendLog(fmt.Sprintf("[%s] planned %d trading day(s) in fast broker mode (workers=%d)",
		time.Now().Format("15:04:05"), len(days), cfg.Workers))

	client := stockbit.NewClient(cfg, nil)
	pacer := worker.NewPacer(cfg.RateLimitRPS, cfg.JitterMinMS, cfg.JitterMaxMS)
	pacer.SetSoftCooldown(time.Duration(cfg.SoftThrottleCooldownSec) * time.Second)
	bp := worker.NewBrokerBackfillPool(client, m.tokens, struct {
		*storage.BroksumRepo
		*storage.LogRepo
	}{broksumRepo, logRepo}, pacer, cfg)
	bp.SetEventHandler(func(ev worker.WorkerEvent) {
		if ev.TotalCount > 0 {
			m.setTotalJobs(runID, ev.TotalCount)
		}
		m.handleWorkerEvent(runID, ev)
	})

	stats, runErr := bp.Run(ctx, days, knownTickers, subset)
	m.mu.Lock()
	if m.active != nil && m.active.ID == runID {
		m.active.TotalJobs = int64(stats.TotalBrokerCalls)
		m.active.Succeeded = stats.SucceededBrokers
		m.active.ZeroTrade = stats.ZeroBrokers
		m.active.Failed = stats.FailedBrokers
		m.active.RowsWritten = stats.RowsWritten
	}
	m.mu.Unlock()
	summary := fmt.Sprintf("mode=broker days=%d/%d brokers=%d ok=%d zero=%d failed=%d rows=%d",
		stats.CompletedDays, stats.TotalDays, stats.TotalBrokerCalls, stats.SucceededBrokers, stats.ZeroBrokers, stats.FailedBrokers, stats.RowsWritten)
	return summary, runErr
}

func (m *CommandManager) runOrderBook(ctx context.Context, runID int64, cfg *config.Config, req CommandRequest) (string, error) {
	tickerRepo := storage.NewTickerRepo(m.pool)
	logRepo := storage.NewLogRepo(m.pool)
	obRepo := storage.NewOrderBookRepo(m.pool)

	p := planner.New(tickerRepo, logRepo, cfg.MarketHolidays)
	tickers, err := p.PlanOrderBookTickers(ctx, req.Tickers, req.AllTickers)
	if err != nil {
		return "", err
	}
	if len(tickers) == 0 {
		return "", fmt.Errorf("no tickers resolved for orderbook capture")
	}
	m.setTotalJobs(runID, int64(len(tickers)))
	m.appendLog(fmt.Sprintf("[%s] capturing orderbook for %d tickers (mock=%v, ignore_market_hours=%v, interval=%ds)",
		time.Now().Format("15:04:05"), len(tickers), req.Mock, req.IgnoreMarketHours, req.IntervalSec))

	var provider stockbit.OrderBookProvider
	if req.Mock {
		provider = stockbit.NewMockOrderBookProvider()
	} else {
		provider = stockbit.NewClient(cfg, nil)
	}
	pacer := worker.NewPacer(cfg.RateLimitRPS, cfg.JitterMinMS, cfg.JitterMaxMS)
	pacer.SetSoftCooldown(time.Duration(cfg.SoftThrottleCooldownSec) * time.Second)
	runner := worker.NewOrderBookRunner(provider, m.tokens, obRepo, logRepo, pacer, cfg)
	runner.SetEventHandler(func(ev worker.WorkerEvent) {
		m.handleWorkerEvent(runID, ev)
	})

	stats, runErr := runner.Run(ctx, worker.OrderBookOptions{
		Tickers:           tickers,
		Interval:          time.Duration(req.IntervalSec) * time.Second,
		IgnoreMarketHours: req.IgnoreMarketHours,
		Mock:              req.Mock,
	})
	m.mu.Lock()
	if m.active != nil && m.active.ID == runID {
		m.active.Succeeded = stats.SnapshotsSaved
		m.active.Failed = stats.FailedCaptures
	}
	m.mu.Unlock()
	summary := fmt.Sprintf("cycles=%d saved=%d failed=%d skipped_closed=%d auth_aborted=%v",
		stats.Cycles, stats.SnapshotsSaved, stats.FailedCaptures, stats.SkippedClosed, stats.AbortedDueToAuth)
	return summary, runErr
}

func (m *CommandManager) setTotalJobs(runID int64, total int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active != nil && m.active.ID == runID {
		m.active.TotalJobs = total
	}
}

func (m *CommandManager) applyBroksumStats(runID int64, stats worker.BroksumRunStats) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active != nil && m.active.ID == runID {
		m.active.TotalJobs = int64(stats.TotalJobs)
		m.active.Succeeded = stats.SucceededJobs
		m.active.ZeroTrade = stats.ZeroTradeJobs
		m.active.Failed = stats.FailedJobs
		m.active.RowsWritten = stats.RowsWritten
	}
}

func (m *CommandManager) handleWorkerEvent(runID int64, ev worker.WorkerEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active == nil || m.active.ID != runID {
		return
	}
	if ev.DoneCount > m.active.CompletedJobs {
		m.active.CompletedJobs = ev.DoneCount
	}

	if ev.WorkerID > 0 {
		ws, ok := m.workers[ev.WorkerID]
		if !ok {
			ws = &WorkerLiveStatus{WorkerID: ev.WorkerID, State: "IDLE"}
			m.workers[ev.WorkerID] = ws
		}
		ws.Ticker = ev.Ticker
		ws.TradeDate = ev.TradeDate
		ws.Attempt = ev.Attempt
		switch ev.Kind {
		case "fetch":
			ws.State = "FETCHING"
			ws.LastMessage = fmt.Sprintf("attempt %d", ev.Attempt)
		case "done":
			ws.State = "DONE"
			ws.Done++
			ws.Rows += int64(ev.Rows)
			ws.LastDurationMS = ev.Duration.Milliseconds()
			ws.LastMessage = fmt.Sprintf("%d rows (%dms)", ev.Rows, ev.Duration.Milliseconds())
			m.active.Succeeded++
			m.active.RowsWritten += int64(ev.Rows)
		case "zero":
			ws.State = "DONE"
			ws.Zero++
			ws.LastDurationMS = ev.Duration.Milliseconds()
			ws.LastMessage = fmt.Sprintf("0 rows (%dms)", ev.Duration.Milliseconds())
			m.active.Succeeded++
			m.active.ZeroTrade++
		case "cooldown", "retry":
			ws.State = "COOLDOWN"
			ws.Retries++
			ws.LastMessage = ev.Message
		case "failed":
			ws.State = "FAILED"
			ws.Failed++
			ws.LastDurationMS = ev.Duration.Milliseconds()
			ws.LastMessage = ev.Message
			m.active.Failed++
		case "auth_abort":
			ws.State = "FAILED"
			ws.LastMessage = ev.Message
		}
	}

	if line := worker.FormatEventLine(ev); line != "" {
		m.appendLogLocked(line)
	}
}

func (m *CommandManager) appendLog(line string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.appendLogLocked(line)
}

func (m *CommandManager) appendLogLocked(line string) {
	const maxLines = 150
	m.logs = append(m.logs, line)
	if len(m.logs) > maxLines {
		m.logs = append([]string(nil), m.logs[len(m.logs)-maxLines:]...)
	}
}

func (m *CommandManager) finishRun(runID int64, summary string, runErr error, canceled bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active == nil || m.active.ID != runID {
		return
	}
	now := time.Now()
	m.active.EndedAt = &now
	m.active.Duration = formatRunDuration(m.active.StartedAt, &now)
	m.active.Summary = summary

	switch {
	case canceled:
		m.active.Status = "CANCELED"
		if runErr != nil {
			m.active.Error = runErr.Error()
		}
	case runErr != nil:
		m.active.Status = "FAILED"
		m.active.Error = runErr.Error()
	default:
		m.active.Status = "COMPLETED"
	}

	for _, ws := range m.workers {
		if ws.State == "FETCHING" || ws.State == "COOLDOWN" {
			ws.State = "IDLE"
		}
	}

	msg := summary
	if m.active.Error != "" {
		msg = strings.TrimSpace(summary + " err=" + m.active.Error)
	}
	m.appendLogLocked(fmt.Sprintf("[%s] finished (%s): %s", now.Format("15:04:05"), m.active.Status, msg))

	m.history = append([]CommandRunRecord{*m.active}, m.history...)
	if len(m.history) > 8 {
		m.history = m.history[:8]
	}
	m.cancel = nil
}

func formatRunDuration(start time.Time, end *time.Time) string {
	ref := time.Now()
	if end != nil {
		ref = *end
	}
	d := ref.Sub(start).Round(time.Second)
	if d < time.Second {
		return ref.Sub(start).Round(time.Millisecond).String()
	}
	return d.String()
}
