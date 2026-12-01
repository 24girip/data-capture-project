package worker

import (
	"fmt"
	"io"
	"sort"
	"sync"
	"time"
)

type WorkerEvent struct {
	Timestamp  time.Time
	WorkerID   int
	Kind       string // fetch | done | zero | retry | cooldown | failed | batch_flush | auth_abort
	Ticker     string
	TradeDate  string
	Attempt    int
	MaxRetries int
	Rows       int
	Duration   time.Duration
	Cooldown   time.Duration
	DoneCount  int64
	TotalCount int64
	Message    string
}

type EventHandler func(WorkerEvent)

type WorkerStats struct {
	WorkerID      int
	Done          int64
	Zero          int64
	Failed        int64
	Retries       int64
	Rows          int64
	TotalDuration time.Duration
}

// TerminalObserver aggregates per-worker stats and prints live execution progress.
type TerminalObserver struct {
	mu      sync.Mutex
	out     io.Writer
	workers map[int]*WorkerStats
	started time.Time
}

func NewTerminalObserver(out io.Writer) *TerminalObserver {
	return &TerminalObserver{
		out:     out,
		workers: make(map[int]*WorkerStats),
		started: time.Now(),
	}
}

func (o *TerminalObserver) ensureWorker(id int) *WorkerStats {
	ws, ok := o.workers[id]
	if !ok {
		ws = &WorkerStats{WorkerID: id}
		o.workers[id] = ws
	}
	return ws
}

func (o *TerminalObserver) Handle(ev WorkerEvent) {
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now()
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	if ev.WorkerID > 0 {
		ws := o.ensureWorker(ev.WorkerID)
		switch ev.Kind {
		case "done":
			ws.Done++
			ws.Rows += int64(ev.Rows)
			ws.TotalDuration += ev.Duration
		case "zero":
			ws.Zero++
			ws.TotalDuration += ev.Duration
		case "failed":
			ws.Failed++
			ws.TotalDuration += ev.Duration
		case "retry", "cooldown":
			ws.Retries++
		}
	}

	if o.out != nil {
		if line := FormatEventLine(ev); line != "" {
			_, _ = fmt.Fprintln(o.out, line)
		}
	}
}

func (o *TerminalObserver) PrintBreakdown() {
	if o.out == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()

	if len(o.workers) == 0 {
		return
	}
	ids := make([]int, 0, len(o.workers))
	for id := range o.workers {
		ids = append(ids, id)
	}
	sort.Ints(ids)

	_, _ = fmt.Fprintf(o.out, "\nworker breakdown (elapsed=%s):\n", time.Since(o.started).Round(time.Millisecond))
	for _, id := range ids {
		ws := o.workers[id]
		jobs := ws.Done + ws.Zero + ws.Failed
		avgMS := int64(0)
		if jobs > 0 {
			avgMS = ws.TotalDuration.Milliseconds() / jobs
		}
		_, _ = fmt.Fprintf(o.out, "  W%d: done=%d zero=%d failed=%d retries=%d rows=%d avg=%dms\n",
			ws.WorkerID, ws.Done, ws.Zero, ws.Failed, ws.Retries, ws.Rows, avgMS)
	}
}

// FormatEventLine returns a single-line human-readable representation for CLI or web logs.
func FormatEventLine(ev WorkerEvent) string {
	ts := ev.Timestamp
	if ts.IsZero() {
		ts = time.Now()
	}
	stamp := ts.Format("15:04:05")
	pct := 0.0
	if ev.TotalCount > 0 {
		pct = float64(ev.DoneCount) * 100.0 / float64(ev.TotalCount)
	}
	prog := fmt.Sprintf("[%4d/%d %5.1f%%]", ev.DoneCount, ev.TotalCount, pct)

	switch ev.Kind {
	case "done":
		extra := ""
		if ev.Message != "" {
			extra = " " + ev.Message
		}
		return fmt.Sprintf("[%s] [W%d] %s DONE  %s %-5s rows=%-3d (%dms)%s",
			stamp, ev.WorkerID, prog, ev.TradeDate, ev.Ticker, ev.Rows, ev.Duration.Milliseconds(), extra)
	case "zero":
		return fmt.Sprintf("[%s] [W%d] %s ZERO  %s %-5s rows=0   (%dms)",
			stamp, ev.WorkerID, prog, ev.TradeDate, ev.Ticker, ev.Duration.Milliseconds())
	case "cooldown":
		return fmt.Sprintf("[%s] [W%d] %s WAIT  %s %-5s attempt=%d/%d cooldown=%s (%s)",
			stamp, ev.WorkerID, prog, ev.TradeDate, ev.Ticker, ev.Attempt, ev.MaxRetries, ev.Cooldown.Round(time.Second), ev.Message)
	case "retry":
		return fmt.Sprintf("[%s] [W%d] %s RETRY %s %-5s attempt=%d/%d (%s)",
			stamp, ev.WorkerID, prog, ev.TradeDate, ev.Ticker, ev.Attempt, ev.MaxRetries, ev.Message)
	case "failed":
		return fmt.Sprintf("[%s] [W%d] %s FAIL  %s %-5s attempt=%d err=%s",
			stamp, ev.WorkerID, prog, ev.TradeDate, ev.Ticker, ev.Attempt, ev.Message)
	case "batch_flush":
		return fmt.Sprintf("[%s] [DB] flushed batch (%s, %dms)",
			stamp, ev.Message, ev.Duration.Milliseconds())
	case "auth_abort":
		return fmt.Sprintf("[%s] [W%d] AUTH ABORT: %s",
			stamp, ev.WorkerID, ev.Message)
	case "quota_pause":
		return fmt.Sprintf("[%s] [W%d] %s PAUSE %s %-5s (%s)",
			stamp, ev.WorkerID, prog, ev.TradeDate, ev.Ticker, ev.Message)
	case "drip_mode":
		return fmt.Sprintf("[%s] [W%d] %s DRIP  %s %-5s (%s)",
			stamp, ev.WorkerID, prog, ev.TradeDate, ev.Ticker, ev.Message)
	default:
		return ""
	}
}
