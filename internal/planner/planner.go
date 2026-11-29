package planner

import (
	"context"
	"fmt"
	"strings"
	"time"
	_ "time/tzdata"

	"stockbit-capture/internal/domain"
)

type TickerLister interface {
	ListActive(ctx context.Context) ([]domain.Ticker, error)
}

type LogChecker interface {
	GetDoneKeys(ctx context.Context, dataType string, from, to time.Time, nonZeroOnly bool) (map[string]struct{}, error)
	UpsertPendingBatch(ctx context.Context, jobs []domain.CaptureJob) error
	ListFailed(ctx context.Context, dataType string, tradeDate *time.Time) ([]domain.CaptureJob, error)
}

type BroksumPlanOptions struct {
	RecheckZero bool
	Tickers     []string
}

type BrokerDayPlan struct {
	TradeDate time.Time
	Tickers   []string
}

type Planner struct {
	tickers  TickerLister
	logs     LogChecker
	holidays map[string]struct{}
	wibLoc   *time.Location
}

func New(tickers TickerLister, logs LogChecker, holidays map[string]struct{}) *Planner {
	loc, err := time.LoadLocation("Asia/Jakarta")
	if err != nil {
		loc = time.FixedZone("WIB", 7*3600)
	}
	if holidays == nil {
		holidays = map[string]struct{}{}
	}
	return &Planner{
		tickers:  tickers,
		logs:     logs,
		holidays: holidays,
		wibLoc:   loc,
	}
}

func CheckpointKey(tradeDate time.Time, ticker string) string {
	return tradeDate.Format("2006-01-02") + "|" + strings.ToUpper(strings.TrimSpace(ticker))
}

func (p *Planner) PlanBroksumBackfill(ctx context.Context, from, to time.Time) ([]domain.CaptureJob, error) {
	return p.PlanBroksumBackfillWithOptions(ctx, from, to, BroksumPlanOptions{})
}

func (p *Planner) PlanBroksumBackfillWithOptions(ctx context.Context, from, to time.Time, opts BroksumPlanOptions) ([]domain.CaptureJob, error) {
	fromDate := dateOnly(from)
	toDate := dateOnly(to)
	if fromDate.After(toDate) {
		return nil, fmt.Errorf("from date %s cannot be after to date %s", fromDate.Format("2006-01-02"), toDate.Format("2006-01-02"))
	}

	active, err := p.tickers.ListActive(ctx)
	if err != nil {
		return nil, err
	}
	active = filterTickersBySet(active, opts.Tickers)

	doneKeys, err := p.logs.GetDoneKeys(ctx, domain.DataTypeBroksum, fromDate, toDate, opts.RecheckZero)
	if err != nil {
		return nil, err
	}

	var jobs []domain.CaptureJob
	for d := fromDate; !d.After(toDate); d = d.AddDate(0, 0, 1) {
		if d.Weekday() == time.Saturday || d.Weekday() == time.Sunday {
			continue
		}
		if _, isHol := p.holidays[d.Format("2006-01-02")]; isHol {
			continue
		}
		for _, t := range active {
			if t.ListedDate != nil && d.Before(dateOnly(*t.ListedDate)) {
				continue
			}
			code := strings.ToUpper(strings.TrimSpace(t.Ticker))
			if code == "" {
				continue
			}
			if _, ok := doneKeys[CheckpointKey(d, code)]; ok {
				continue
			}
			jobs = append(jobs, domain.CaptureJob{
				TradeDate:       d,
				Ticker:          code,
				DataType:        domain.DataTypeBroksum,
				UseLatestPeriod: false,
			})
		}
	}

	if err := p.logs.UpsertPendingBatch(ctx, jobs); err != nil {
		return nil, err
	}
	return jobs, nil
}

func (p *Planner) PlanBroksumDaily(ctx context.Context, dateStr string) ([]domain.CaptureJob, error) {
	return p.PlanBroksumDailyWithOptions(ctx, dateStr, BroksumPlanOptions{})
}

func (p *Planner) PlanBroksumDailyWithOptions(ctx context.Context, dateStr string, opts BroksumPlanOptions) ([]domain.CaptureJob, error) {
	var (
		targetDate      time.Time
		useLatestPeriod bool
	)
	if strings.TrimSpace(dateStr) == "" {
		nowWIB := time.Now().In(p.wibLoc)
		targetDate = dateOnly(nowWIB)
		useLatestPeriod = true
	} else {
		dt, err := time.Parse("2006-01-02", strings.TrimSpace(dateStr))
		if err != nil {
			return nil, fmt.Errorf("invalid --date %q (expected YYYY-MM-DD): %w", dateStr, err)
		}
		targetDate = dateOnly(dt)
		useLatestPeriod = false
	}

	active, err := p.tickers.ListActive(ctx)
	if err != nil {
		return nil, err
	}
	active = filterTickersBySet(active, opts.Tickers)

	doneKeys, err := p.logs.GetDoneKeys(ctx, domain.DataTypeBroksum, targetDate, targetDate, opts.RecheckZero)
	if err != nil {
		return nil, err
	}

	var jobs []domain.CaptureJob
	for _, t := range active {
		if t.ListedDate != nil && targetDate.Before(dateOnly(*t.ListedDate)) {
			continue
		}
		code := strings.ToUpper(strings.TrimSpace(t.Ticker))
		if code == "" {
			continue
		}
		if _, ok := doneKeys[CheckpointKey(targetDate, code)]; ok {
			continue
		}
		jobs = append(jobs, domain.CaptureJob{
			TradeDate:       targetDate,
			Ticker:          code,
			DataType:        domain.DataTypeBroksum,
			UseLatestPeriod: useLatestPeriod,
		})
	}

	if err := p.logs.UpsertPendingBatch(ctx, jobs); err != nil {
		return nil, err
	}
	return jobs, nil
}

func (p *Planner) PlanBrokerBackfillDays(ctx context.Context, from, to time.Time, opts BroksumPlanOptions) ([]BrokerDayPlan, error) {
	fromDate := dateOnly(from)
	toDate := dateOnly(to)
	if fromDate.After(toDate) {
		return nil, fmt.Errorf("from date %s cannot be after to date %s", fromDate.Format("2006-01-02"), toDate.Format("2006-01-02"))
	}

	active, err := p.tickers.ListActive(ctx)
	if err != nil {
		return nil, err
	}
	active = filterTickersBySet(active, opts.Tickers)

	doneKeys, err := p.logs.GetDoneKeys(ctx, domain.DataTypeBroksum, fromDate, toDate, opts.RecheckZero)
	if err != nil {
		return nil, err
	}

	var days []BrokerDayPlan
	for d := fromDate; !d.After(toDate); d = d.AddDate(0, 0, 1) {
		if d.Weekday() == time.Saturday || d.Weekday() == time.Sunday {
			continue
		}
		if _, isHol := p.holidays[d.Format("2006-01-02")]; isHol {
			continue
		}

		var dayTickers []string
		needsWork := false
		for _, t := range active {
			if t.ListedDate != nil && d.Before(dateOnly(*t.ListedDate)) {
				continue
			}
			code := strings.ToUpper(strings.TrimSpace(t.Ticker))
			if code == "" {
				continue
			}
			dayTickers = append(dayTickers, code)
			if _, ok := doneKeys[CheckpointKey(d, code)]; !ok {
				needsWork = true
			}
		}
		if needsWork && len(dayTickers) > 0 {
			days = append(days, BrokerDayPlan{
				TradeDate: d,
				Tickers:   dayTickers,
			})
		}
	}
	return days, nil
}

func filterTickersBySet(active []domain.Ticker, subset []string) []domain.Ticker {
	if len(subset) == 0 {
		return active
	}
	allow := make(map[string]struct{}, len(subset))
	for _, s := range subset {
		if code := strings.ToUpper(strings.TrimSpace(s)); code != "" {
			allow[code] = struct{}{}
		}
	}
	if len(allow) == 0 {
		return active
	}
	out := make([]domain.Ticker, 0, len(allow))
	for _, t := range active {
		if _, ok := allow[strings.ToUpper(strings.TrimSpace(t.Ticker))]; ok {
			out = append(out, t)
		}
	}
	return out
}

// ParseTickersCSV splits and uppercases a comma-separated ticker filter list.
func ParseTickersCSV(csv string) []string {
	seen := make(map[string]struct{})
	var out []string
	for _, part := range strings.Split(csv, ",") {
		code := strings.ToUpper(strings.TrimSpace(part))
		if code == "" {
			continue
		}
		if _, exists := seen[code]; exists {
			continue
		}
		seen[code] = struct{}{}
		out = append(out, code)
	}
	return out
}

func (p *Planner) PlanBroksumRetry(ctx context.Context, dateStr string) ([]domain.CaptureJob, error) {
	var datePtr *time.Time
	if s := strings.TrimSpace(dateStr); s != "" {
		dt, err := time.Parse("2006-01-02", s)
		if err != nil {
			return nil, fmt.Errorf("invalid --date %q (expected YYYY-MM-DD): %w", dateStr, err)
		}
		d := dateOnly(dt)
		datePtr = &d
	}
	return p.logs.ListFailed(ctx, domain.DataTypeBroksum, datePtr)
}

func (p *Planner) PlanOrderBookTickers(ctx context.Context, tickersCSV string, all bool) ([]string, error) {
	if all {
		active, err := p.tickers.ListActive(ctx)
		if err != nil {
			return nil, err
		}
		out := make([]string, 0, len(active))
		for _, t := range active {
			code := strings.ToUpper(strings.TrimSpace(t.Ticker))
			if code != "" {
				out = append(out, code)
			}
		}
		return out, nil
	}

	seen := make(map[string]struct{})
	var out []string
	for _, part := range strings.Split(tickersCSV, ",") {
		code := strings.ToUpper(strings.TrimSpace(part))
		if code == "" {
			continue
		}
		if _, exists := seen[code]; exists {
			continue
		}
		seen[code] = struct{}{}
		out = append(out, code)
	}
	return out, nil
}

// IsIDXMarketOpen checks whether t falls inside regular IDX trading sessions in WIB:
// Mon-Thu: 09:00-12:00 & 13:30-16:00 WIB; Fri: 09:00-11:30 & 14:00-16:00 WIB.
func IsIDXMarketOpen(t time.Time) bool {
	loc, err := time.LoadLocation("Asia/Jakarta")
	if err != nil {
		loc = time.FixedZone("WIB", 7*3600)
	}
	wib := t.In(loc)
	wd := wib.Weekday()
	if wd == time.Saturday || wd == time.Sunday {
		return false
	}
	mins := wib.Hour()*60 + wib.Minute()
	if wd == time.Friday {
		return (mins >= 9*60 && mins < 11*60+30) || (mins >= 14*60 && mins < 16*60)
	}
	return (mins >= 9*60 && mins < 12*60) || (mins >= 13*60+30 && mins < 16*60)
}

func dateOnly(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
}
