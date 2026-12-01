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
	SkipTradeBook     bool
	TradeBookWait     bool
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
	cmdLine, normReq, fromDate, toDate, workers, err := buildCommandSpec(req, m.cfg.Workers)
	if err != nil {
		return err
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
		Action:      normReq.Action,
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

	go m.execute(ctx, runID, normReq, fromDate, toDate, workers)
	return nil
}

func buildCommandSpec(req CommandRequest, defaultWorkers int) (string, CommandRequest, time.Time, time.Time, int, error) {
	action := strings.TrimSpace(req.Action)
	req.Action = action
	workers := defaultWorkers
	if req.Workers > 0 {
		workers = req.Workers
	} else if action == "done-detail-capture" && workers > 2 {
		workers = 2
	}
	if workers < 1 {
		workers = 1
	}

	req.Tickers = normalizeTickersCSV(req.Tickers)

	var (
		fromDate time.Time
		toDate   time.Time
		err      error
		cmdLine  string
	)

	switch action {
	case "capture":
		if req.Date != "" {
			if _, err = time.Parse("2006-01-02", req.Date); err != nil {
				return "", req, fromDate, toDate, 0, fmt.Errorf("invalid date %q (expected YYYY-MM-DD)", req.Date)
			}
		}
		cmdLine = fmt.Sprintf("stockbit-capture capture --workers %d", workers)
		if req.Date != "" {
			cmdLine += " --date " + req.Date
		}
		if req.Tickers != "" {
			cmdLine += " --tickers " + req.Tickers
		}
		if req.RecheckZero {
			cmdLine += " --recheck-zero"
		}
		if req.SkipTradeBook {
			cmdLine += " --skip-trade-book"
		} else if req.TradeBookWait {
			cmdLine += " --trade-book-wait"
		}
	case "broksum-daily":
		if req.Date != "" {
			if _, err = time.Parse("2006-01-02", req.Date); err != nil {
				return "", req, fromDate, toDate, 0, fmt.Errorf("invalid date %q (expected YYYY-MM-DD)", req.Date)
			}
		}
		cmdLine = fmt.Sprintf("stockbit-capture broksum daily --workers %d", workers)
		if req.Date != "" {
			cmdLine += " --date " + req.Date
		}
		if req.Tickers != "" {
			cmdLine += " --tickers " + req.Tickers
		}
		if req.RecheckZero {
			cmdLine += " --recheck-zero"
		}
		if req.SkipTradeBook {
			cmdLine += " --skip-trade-book"
		} else if req.TradeBookWait {
			cmdLine += " --trade-book-wait"
		}
	case "broksum-backfill":
		fromDate, err = time.Parse("2006-01-02", req.From)
		if err != nil {
			return "", req, fromDate, toDate, 0, fmt.Errorf("invalid --from date %q (expected YYYY-MM-DD)", req.From)
		}
		toDate, err = time.Parse("2006-01-02", req.To)
		if err != nil {
			return "", req, fromDate, toDate, 0, fmt.Errorf("invalid --to date %q (expected YYYY-MM-DD)", req.To)
		}
		if fromDate.After(toDate) {
			return "", req, fromDate, toDate, 0, fmt.Errorf("from date %s cannot be after to date %s", req.From, req.To)
		}
		mode := strings.ToLower(strings.TrimSpace(req.Mode))
		if mode == "" || mode == "auto" {
			if req.Tickers != "" {
				mode = "ticker"
			} else {
				mode = "broker"
			}
		}
		if mode != "broker" && mode != "ticker" {
			return "", req, fromDate, toDate, 0, fmt.Errorf("invalid backfill mode %q (expected auto, broker, or ticker)", req.Mode)
		}
		req.Mode = mode
		cmdLine = fmt.Sprintf("stockbit-capture broksum backfill --from %s --to %s --mode %s --workers %d", req.From, req.To, mode, workers)
		if req.Tickers != "" {
			cmdLine += " --tickers " + req.Tickers
		}
		if req.RecheckZero {
			cmdLine += " --recheck-zero"
		}
	case "broksum-retry":
		if req.Date != "" {
			if _, err = time.Parse("2006-01-02", req.Date); err != nil {
				return "", req, fromDate, toDate, 0, fmt.Errorf("invalid date %q (expected YYYY-MM-DD)", req.Date)
			}
		}
		cmdLine = fmt.Sprintf("stockbit-capture broksum retry --workers %d", workers)
		if req.Date != "" {
			cmdLine += " --date " + req.Date
		}
		if req.TradeBookWait {
			cmdLine += " --trade-book-wait"
		}
	case "orderbook-capture":
		req.AllTickers = req.AllTickers && req.Tickers == ""
		if !req.AllTickers && req.Tickers == "" {
			return "", req, fromDate, toDate, 0, fmt.Errorf("specify tickers (e.g. BUMI,BBCA) or select All Active Tickers")
		}
		cmdLine = "stockbit-capture orderbook capture"
		if req.AllTickers {
			cmdLine += " --all"
		} else {
			cmdLine += " --tickers " + req.Tickers
		}
		cmdLine += fmt.Sprintf(" --workers %d", workers)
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
		return "", req, fromDate, toDate, 0, fmt.Errorf("unsupported command action %q", action)
	}

	return cmdLine, req, fromDate, toDate, workers, nil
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
	case "capture":
		dailySummary, dailyErr := m.runFastDaily(ctx, runID, &cfgCopy, req)
		if dailyErr != nil || ctx.Err() != nil {
			summary, runErr = dailySummary, dailyErr
			break
		}
		obReq := req
		obReq.AllTickers = strings.TrimSpace(req.Tickers) == ""
		obReq.IgnoreMarketHours = true
		obSummary, obErr := m.runOrderBook(ctx, runID, &cfgCopy, obReq)
		summary = dailySummary + " · orderbook(" + obSummary + ")"
		runErr = obErr
	case "broksum-daily":
		summary, runErr = m.runFastDaily(ctx, runID, &cfgCopy, req)
	case "broksum-backfill":
		if req.Mode == "broker" {
			summary, runErr = m.runBrokerBackfill(ctx, runID, &cfgCopy, fromDate, toDate, req)
		} else {
			summary, runErr = m.runBroksumAndTradeBook(ctx, runID, &cfgCopy,
				func(p *planner.Planner) ([]domain.CaptureJob, error) {
					return p.PlanBroksumBackfillWithOptions(ctx, fromDate, toDate, planner.BroksumPlanOptions{
						RecheckZero: req.RecheckZero,
						Tickers:     planner.ParseTickersCSV(req.Tickers),
					})
				},
				nil,
			)
		}
	case "broksum-retry":
		if req.TradeBookWait {
			cfgCopy.TradeBookWaitOnQuota = true
		}
		summary, runErr = m.runBroksumAndTradeBook(ctx, runID, &cfgCopy,
			func(p *planner.Planner) ([]domain.CaptureJob, error) {
				return p.PlanBroksumRetry(ctx, req.Date)
			},
			func(p *planner.Planner) ([]domain.CaptureJob, error) {
				return p.PlanTradeBookRetry(ctx, req.Date)
			},
		)
	case "orderbook-capture":
		summary, runErr = m.runOrderBook(ctx, runID, &cfgCopy, req)
	}

	m.finishRun(runID, summary, runErr, ctx.Err() != nil)
}

func (m *CommandManager) runFastDaily(ctx context.Context, runID int64, cfg *config.Config, req CommandRequest) (string, error) {
	tickerRepo := storage.NewTickerRepo(m.pool)
	logRepo := storage.NewLogRepo(m.pool)
	broksumRepo := storage.NewBroksumRepo(m.pool)
	tradeBookRepo := storage.NewTradeBookRepo(m.pool)

	client := stockbit.NewClient(cfg, nil)
	targetDate, err := worker.ResolveDailyTradeDate(ctx, req.Date, client, m.tokens)
	if err != nil {
		return "", err
	}
	targetDateStr := targetDate.Format("2006-01-02")
	if strings.TrimSpace(req.Date) == "" {
		m.appendLog(fmt.Sprintf("[%s] resolved latest published IDX trade date: %s", time.Now().Format("15:04:05"), targetDateStr))
	}

	p := planner.New(tickerRepo, logRepo, cfg.MarketHolidays)
	tickerSubset := planner.ParseTickersCSV(req.Tickers)
	pacer := worker.NewPacer(cfg.RateLimitRPS, cfg.JitterMinMS, cfg.JitterMaxMS)
	pacer.SetSoftCooldown(time.Duration(cfg.SoftThrottleCooldownSec) * time.Second)

	var (
		parts       []string
		firstErr    error
		phase1Done  int64
		p1Succeeded int64
		p1Zero      int64
		p1Failed    int64
		p1Rows      int64
	)

	if len(tickerSubset) >= 1 && len(tickerSubset) <= 2 {
		jobs, err := p.PlanBroksumDailyWithOptions(ctx, targetDateStr, planner.BroksumPlanOptions{
			RecheckZero: req.RecheckZero,
			Tickers:     tickerSubset,
		})
		if err != nil {
			return "", err
		}
		if len(jobs) == 0 {
			m.appendLog(fmt.Sprintf("[%s] broksum: no pending/failed ticker jobs for %s", time.Now().Format("15:04:05"), targetDateStr))
		} else {
			m.setTotalJobs(runID, int64(len(jobs)))
			m.appendLog(fmt.Sprintf("[%s] phase 1 broksum (ticker mode): %d jobs for %s (workers=%d)",
				time.Now().Format("15:04:05"), len(jobs), targetDateStr, cfg.Workers))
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
			phase1Done = int64(stats.TotalJobs)
			p1Succeeded, p1Zero, p1Failed, p1Rows = stats.SucceededJobs, stats.ZeroTradeJobs, stats.FailedJobs, stats.RowsWritten
			parts = append(parts, fmt.Sprintf("broksum(mode=ticker ok=%d zero=%d fail=%d rows=%d)",
				stats.SucceededJobs, stats.ZeroTradeJobs, stats.FailedJobs, stats.RowsWritten))
			if stats.AbortedDueToAuth || ctx.Err() != nil {
				return strings.Join(parts, " · "), runErr
			}
			firstErr = runErr
		}
	} else {
		days, err := p.PlanBrokerBackfillDays(ctx, targetDate, targetDate, planner.BroksumPlanOptions{
			RecheckZero: req.RecheckZero,
			Tickers:     tickerSubset,
		})
		if err != nil {
			return "", err
		}
		if len(days) == 0 {
			m.appendLog(fmt.Sprintf("[%s] broksum: already complete for %s", time.Now().Format("15:04:05"), targetDateStr))
		} else {
			knownTickers, err := tickerRepo.ListAllCodes(ctx)
			if err != nil {
				return "", err
			}
			m.appendLog(fmt.Sprintf("[%s] phase 1 broksum (broker mode): target=%s (workers=%d, rps=%.1f)",
				time.Now().Format("15:04:05"), targetDateStr, cfg.Workers, cfg.RateLimitRPS))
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
			stats, runErr := bp.Run(ctx, days, knownTickers, tickerSubset)
			phase1Done = int64(stats.TotalBrokerCalls)
			p1Succeeded, p1Zero, p1Failed, p1Rows = stats.SucceededBrokers, stats.ZeroBrokers, stats.FailedBrokers, stats.RowsWritten
			parts = append(parts, fmt.Sprintf("broksum(mode=broker ok=%d zero=%d fail=%d rows=%d)",
				stats.SucceededBrokers, stats.ZeroBrokers, stats.FailedBrokers, stats.RowsWritten))
			if stats.AbortedDueToAuth || ctx.Err() != nil {
				return strings.Join(parts, " · "), runErr
			}
			firstErr = runErr
		}
	}

	if req.SkipTradeBook {
		m.appendLog(fmt.Sprintf("[%s] phase 2 trade-book: skipped (--skip-trade-book)", time.Now().Format("15:04:05")))
		parts = append(parts, "tradebook(skipped)")
		return strings.Join(parts, " · "), firstErr
	}

	var tbTargets []string
	if len(tickerSubset) > 0 {
		tbTargets = tickerSubset
	} else {
		ranked, err := broksumRepo.ListTickersByTurnover(ctx, targetDateStr, cfg.TradeBookTopN)
		if err != nil {
			return strings.Join(parts, " · "), err
		}
		if len(ranked) == 0 {
			m.appendLog(fmt.Sprintf("[%s] trade-book: no traded tickers for %s; skipped phase 2", time.Now().Format("15:04:05"), targetDateStr))
			parts = append(parts, "tradebook(skipped=0-traded)")
			return strings.Join(parts, " · "), firstErr
		}
		tbTargets = ranked
	}

	tbJobs, err := p.PlanTradeBookDailyWithOptions(ctx, targetDateStr, planner.BroksumPlanOptions{
		RecheckZero: req.RecheckZero,
		Tickers:     tbTargets,
	})
	if err != nil {
		return strings.Join(parts, " · "), err
	}
	planner.SortJobsByTickerOrder(tbJobs, tbTargets)
	if len(tbJobs) == 0 {
		m.appendLog(fmt.Sprintf("[%s] trade-book: no pending/failed jobs for %s (top_n=%d)",
			time.Now().Format("15:04:05"), targetDateStr, cfg.TradeBookTopN))
		parts = append(parts, "tradebook(complete)")
	} else {
		tbCfg := *cfg
		if (req.Workers <= 0 || req.Workers == m.cfg.Workers) && tbCfg.Workers < 8 {
			tbCfg.Workers = 8
		}
		if req.TradeBookWait {
			tbCfg.TradeBookWaitOnQuota = true
		}
		tbPacer := worker.NewPacer(cfg.TradeBookRPS, cfg.JitterMinMS, cfg.JitterMaxMS)
		tbPacer.SetSoftCooldown(time.Duration(cfg.SoftThrottleCooldownSec) * time.Second)

		m.setTotalJobs(runID, phase1Done+int64(len(tbJobs)))
		m.appendLog(fmt.Sprintf("[%s] phase 2 trade-book: %d jobs for %s (top_n=%d, workers=%d, rps=%.1f)",
			time.Now().Format("15:04:05"), len(tbJobs), targetDateStr, cfg.TradeBookTopN, tbCfg.Workers, cfg.TradeBookRPS))

		tp := worker.NewTradeBookPool(client, m.tokens, tradeBookRepo, logRepo, tbPacer, &tbCfg)
		tp.SetNotFoundHandler(func(nfCtx context.Context, ticker string) {
			if err := tickerRepo.SetActive(nfCtx, ticker, false); err == nil {
				m.appendLog(fmt.Sprintf("[%s] deactivated 404 ticker %s in master_tickers", time.Now().Format("15:04:05"), ticker))
			}
		})
		tp.SetEventHandler(func(ev worker.WorkerEvent) {
			ev.DoneCount += phase1Done
			ev.TotalCount += phase1Done
			m.handleWorkerEvent(runID, ev)
		})

		tbStats, tbErr := tp.Run(ctx, tbJobs)
		m.mu.Lock()
		if m.active != nil && m.active.ID == runID {
			m.active.TotalJobs = phase1Done + int64(tbStats.TotalJobs)
			m.active.Succeeded = p1Succeeded + tbStats.SucceededJobs
			m.active.ZeroTrade = p1Zero + tbStats.ZeroTradeJobs
			m.active.Failed = p1Failed + tbStats.FailedJobs
			m.active.RowsWritten = p1Rows + tbStats.RowsWritten
		}
		m.mu.Unlock()
		if tbStats.PausedDueToQuota {
			rem := int64(tbStats.TotalJobs) - tbStats.SucceededJobs - tbStats.FailedJobs
			m.appendLog(fmt.Sprintf("[%s] trade-book paused due to 2 req/min degraded quota (%d PENDING); re-run later or enable slow drip", time.Now().Format("15:04:05"), rem))
			parts = append(parts, fmt.Sprintf("tradebook(top=%d ok=%d zero=%d fail=%d levels=%d paused=quota)",
				cfg.TradeBookTopN, tbStats.SucceededJobs, tbStats.ZeroTradeJobs, tbStats.FailedJobs, tbStats.RowsWritten))
		} else {
			parts = append(parts, fmt.Sprintf("tradebook(top=%d ok=%d zero=%d fail=%d levels=%d)",
				cfg.TradeBookTopN, tbStats.SucceededJobs, tbStats.ZeroTradeJobs, tbStats.FailedJobs, tbStats.RowsWritten))
		}
		if firstErr == nil {
			firstErr = tbErr
		}
	}

	if len(parts) == 0 {
		return "no pending/failed jobs to execute", firstErr
	}
	return strings.Join(parts, " · "), firstErr
}

func (m *CommandManager) runBroksumAndTradeBook(
	ctx context.Context,
	runID int64,
	cfg *config.Config,
	planFn func(*planner.Planner) ([]domain.CaptureJob, error),
	tbPlanFn func(*planner.Planner) ([]domain.CaptureJob, error),
) (string, error) {
	tickerRepo := storage.NewTickerRepo(m.pool)
	logRepo := storage.NewLogRepo(m.pool)
	broksumRepo := storage.NewBroksumRepo(m.pool)
	tradeBookRepo := storage.NewTradeBookRepo(m.pool)

	p := planner.New(tickerRepo, logRepo, cfg.MarketHolidays)
	jobs, err := planFn(p)
	if err != nil {
		return "", err
	}

	client := stockbit.NewClient(cfg, nil)
	pacer := worker.NewPacer(cfg.RateLimitRPS, cfg.JitterMinMS, cfg.JitterMaxMS)
	pacer.SetSoftCooldown(time.Duration(cfg.SoftThrottleCooldownSec) * time.Second)

	var (
		parts    []string
		firstErr error
	)

	if len(jobs) == 0 {
		m.appendLog(fmt.Sprintf("[%s] no pending/failed broksum jobs matched", time.Now().Format("15:04:05")))
	} else {
		m.setTotalJobs(runID, int64(len(jobs)))
		m.appendLog(fmt.Sprintf("[%s] planned %d broksum jobs (workers=%d, cooldown=%ds)",
			time.Now().Format("15:04:05"), len(jobs), cfg.Workers, cfg.SoftThrottleCooldownSec))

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
		parts = append(parts, fmt.Sprintf("broksum(ok=%d zero=%d fail=%d rows=%d)",
			stats.SucceededJobs, stats.ZeroTradeJobs, stats.FailedJobs, stats.RowsWritten))
		if stats.AbortedDueToAuth || ctx.Err() != nil {
			return strings.Join(parts, " · "), runErr
		}
		firstErr = runErr
	}

	if tbPlanFn != nil {
		tbJobs, err := tbPlanFn(p)
		if err != nil {
			return strings.Join(parts, " · "), err
		}
		if len(tbJobs) == 0 {
			m.appendLog(fmt.Sprintf("[%s] no pending/failed trade-book jobs matched", time.Now().Format("15:04:05")))
		} else {
			m.mu.Lock()
			if m.active != nil && m.active.ID == runID {
				m.active.TotalJobs = int64(len(jobs) + len(tbJobs))
			}
			m.mu.Unlock()
			m.appendLog(fmt.Sprintf("[%s] planned %d trade-book jobs (workers=%d, cooldown=%ds)",
				time.Now().Format("15:04:05"), len(tbJobs), cfg.Workers, cfg.SoftThrottleCooldownSec))

			tp := worker.NewTradeBookPool(client, m.tokens, tradeBookRepo, logRepo, pacer, cfg)
			tp.SetNotFoundHandler(func(nfCtx context.Context, ticker string) {
				if err := tickerRepo.SetActive(nfCtx, ticker, false); err == nil {
					m.appendLog(fmt.Sprintf("[%s] deactivated 404 ticker %s in master_tickers", time.Now().Format("15:04:05"), ticker))
				}
			})
			tp.SetEventHandler(func(ev worker.WorkerEvent) {
				ev.DoneCount += int64(len(jobs))
				ev.TotalCount += int64(len(jobs))
				m.handleWorkerEvent(runID, ev)
			})

			tbStats, tbErr := tp.Run(ctx, tbJobs)
			if tbStats.PausedDueToQuota {
				rem := int64(tbStats.TotalJobs) - tbStats.SucceededJobs - tbStats.FailedJobs
				m.appendLog(fmt.Sprintf("[%s] trade-book paused due to 2 req/min degraded quota (%d PENDING); re-run later or enable slow drip", time.Now().Format("15:04:05"), rem))
				parts = append(parts, fmt.Sprintf("tradebook(ok=%d zero=%d fail=%d levels=%d paused=quota)",
					tbStats.SucceededJobs, tbStats.ZeroTradeJobs, tbStats.FailedJobs, tbStats.RowsWritten))
			} else {
				parts = append(parts, fmt.Sprintf("tradebook(ok=%d zero=%d fail=%d levels=%d)",
					tbStats.SucceededJobs, tbStats.ZeroTradeJobs, tbStats.FailedJobs, tbStats.RowsWritten))
			}
			if firstErr == nil {
				firstErr = tbErr
			}
		}
	}

	if len(parts) == 0 {
		return "no pending/failed jobs to execute", firstErr
	}
	return strings.Join(parts, " · "), firstErr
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
			if ev.Message != "" {
				ws.LastMessage = ev.Message
			} else {
				ws.LastMessage = fmt.Sprintf("attempt %d", ev.Attempt)
			}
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
		case "cooldown", "retry", "drip_mode":
			ws.State = "COOLDOWN"
			ws.Retries++
			ws.LastMessage = ev.Message
		case "quota_pause":
			ws.State = "IDLE"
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

func normalizeTickersCSV(raw string) string {
	return strings.Join(planner.ParseTickersCSV(raw), ",")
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
