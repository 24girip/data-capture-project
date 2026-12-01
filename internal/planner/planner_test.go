package planner

import (
	"context"
	"testing"
	"time"

	"stockbit-capture/internal/domain"
)

type fakeTickerLister struct {
	tickers []domain.Ticker
}

func (f *fakeTickerLister) ListActive(_ context.Context) ([]domain.Ticker, error) {
	return f.tickers, nil
}

type fakeLogChecker struct {
	doneKeys        map[string]struct{}
	lastNonZeroOnly bool
	pending         []domain.CaptureJob
	failed          []domain.CaptureJob
}

func (f *fakeLogChecker) GetDoneKeys(_ context.Context, _ string, _, _ time.Time, nonZeroOnly bool) (map[string]struct{}, error) {
	f.lastNonZeroOnly = nonZeroOnly
	return f.doneKeys, nil
}

func (f *fakeLogChecker) UpsertPendingBatch(_ context.Context, jobs []domain.CaptureJob) error {
	f.pending = append(f.pending, jobs...)
	return nil
}

func (f *fakeLogChecker) ListFailed(_ context.Context, _ string, date *time.Time) ([]domain.CaptureJob, error) {
	if date == nil {
		return f.failed, nil
	}
	var out []domain.CaptureJob
	for _, j := range f.failed {
		if j.TradeDate.Equal(*date) {
			out = append(out, j)
		}
	}
	return out, nil
}

func TestPlanBroksumBackfillSkipsWeekendsHolidaysListedDateAndDone(t *testing.T) {
	listedGoto := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)
	tickers := &fakeTickerLister{
		tickers: []domain.Ticker{
			{Ticker: "BUMI", IsActive: true},
			{Ticker: "GOTO", IsActive: true, ListedDate: &listedGoto},
		},
	}
	logs := &fakeLogChecker{
		doneKeys: map[string]struct{}{
			"2026-11-19|BUMI": {},
		},
	}
	holidays := map[string]struct{}{
		"2026-11-23": {}, // Monday holiday
	}

	p := New(tickers, logs, holidays)
	from := time.Date(2026, 11, 19, 0, 0, 0, 0, time.UTC) // Thu
	to := time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC)   // Tue

	jobs, err := p.PlanBroksumBackfill(context.Background(), from, to)
	if err != nil {
		t.Fatalf("PlanBroksumBackfill error: %v", err)
	}

	// Valid dates:
	// 2026-11-19 (Thu): BUMI is DONE, GOTO not listed yet -> 0 jobs
	// 2026-11-20 (Fri): BUMI, GOTO -> 2 jobs
	// 2026-11-21 (Sat), 22 (Sun): skipped
	// 2026-11-23 (Mon): holiday -> skipped
	// 2026-11-24 (Tue): BUMI, GOTO -> 2 jobs
	if len(jobs) != 4 {
		t.Fatalf("len(jobs) = %d, want 4 (%+v)", len(jobs), jobs)
	}
}

func TestPlanBroksumDailyFlags(t *testing.T) {
	tickers := &fakeTickerLister{tickers: []domain.Ticker{{Ticker: "BBCA", IsActive: true}}}
	logs := &fakeLogChecker{doneKeys: map[string]struct{}{}}
	p := New(tickers, logs, nil)

	// No --date uses BROKER_SUMMARY_PERIOD_LATEST.
	jobsDefault, err := p.PlanBroksumDaily(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(jobsDefault) != 1 || !jobsDefault[0].UseLatestPeriod {
		t.Fatalf("expected UseLatestPeriod=true when date omitted: %+v", jobsDefault)
	}

	// Explicit --date uses from/to range.
	jobsExplicit, err := p.PlanBroksumDaily(context.Background(), "2026-11-23")
	if err != nil {
		t.Fatal(err)
	}
	if len(jobsExplicit) != 1 || jobsExplicit[0].UseLatestPeriod {
		t.Fatalf("expected UseLatestPeriod=false when date supplied: %+v", jobsExplicit)
	}
}

func TestIsIDXMarketOpen(t *testing.T) {
	wib := time.FixedZone("WIB", 7*3600)
	holidays := map[string]struct{}{"2026-11-24": {}}
	cases := []struct {
		name string
		t    time.Time
		want bool
	}{
		{"Mon pre-open before 08:45", time.Date(2026, 11, 23, 8, 44, 0, 0, wib), false},
		{"Mon pre-open start 08:45", time.Date(2026, 11, 23, 8, 45, 0, 0, wib), true},
		{"Mon session 1", time.Date(2026, 11, 23, 10, 0, 0, 0, wib), true},
		{"Mon lunch break", time.Date(2026, 11, 23, 12, 30, 0, 0, wib), false},
		{"Mon session 2", time.Date(2026, 11, 23, 14, 0, 0, 0, wib), true},
		{"Mon pre-close/post-close 16:00", time.Date(2026, 11, 23, 16, 0, 0, 0, wib), true},
		{"Mon post-close 16:14", time.Date(2026, 11, 23, 16, 14, 0, 0, wib), true},
		{"Mon closed 16:15", time.Date(2026, 11, 23, 16, 15, 0, 0, wib), false},
		{"Configured holiday closed", time.Date(2026, 11, 24, 10, 0, 0, 0, wib), false},
		{"Fri pre-open 08:50", time.Date(2026, 11, 27, 8, 50, 0, 0, wib), true},
		{"Fri session 1 open", time.Date(2026, 11, 27, 11, 0, 0, 0, wib), true},
		{"Fri Friday prayer break", time.Date(2026, 11, 27, 12, 0, 0, 0, wib), false},
		{"Fri session 2 open", time.Date(2026, 11, 27, 14, 15, 0, 0, wib), true},
		{"Fri post-close 16:10", time.Date(2026, 11, 27, 16, 10, 0, 0, wib), true},
		{"Fri closed 16:15", time.Date(2026, 11, 27, 16, 15, 0, 0, wib), false},
		{"Saturday closed", time.Date(2026, 11, 28, 10, 0, 0, 0, wib), false},
	}
	for _, tc := range cases {
		if got := IsIDXMarketOpen(tc.t, holidays); got != tc.want {
			t.Errorf("%s: IsIDXMarketOpen(%v) = %v, want %v", tc.name, tc.t, got, tc.want)
		}
	}
}

func TestPlanBroksumWithOptionsRecheckZeroAndTickers(t *testing.T) {
	tickers := &fakeTickerLister{
		tickers: []domain.Ticker{
			{Ticker: "BBCA", IsActive: true},
			{Ticker: "BBRI", IsActive: true},
			{Ticker: "BUMI", IsActive: true},
		},
	}
	logs := &fakeLogChecker{doneKeys: map[string]struct{}{}}
	p := New(tickers, logs, nil)

	d := time.Date(2026, 11, 18, 0, 0, 0, 0, time.UTC)
	jobs, err := p.PlanBroksumBackfillWithOptions(context.Background(), d, d, BroksumPlanOptions{
		RecheckZero: true,
		Tickers:     ParseTickersCSV("bbca, invalid"),
	})
	if err != nil {
		t.Fatalf("PlanBroksumBackfillWithOptions error: %v", err)
	}
	if !logs.lastNonZeroOnly {
		t.Fatal("expected RecheckZero=true to pass nonZeroOnly=true to GetDoneKeys")
	}
	if len(jobs) != 1 || jobs[0].Ticker != "BBCA" {
		t.Fatalf("expected only BBCA job, got %+v", jobs)
	}
}

func TestPlanBrokerBackfillDaysSkipsDoneDatesAndUnlisted(t *testing.T) {
	listedGoto := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)
	tickers := &fakeTickerLister{
		tickers: []domain.Ticker{
			{Ticker: "BBCA", IsActive: true},
			{Ticker: "GOTO", IsActive: true, ListedDate: &listedGoto},
		},
	}
	logs := &fakeLogChecker{
		doneKeys: map[string]struct{}{
			"2026-11-19|BBCA": {},
			"2026-11-20|BBCA": {},
		},
	}
	holidays := map[string]struct{}{"2026-11-23": {}}
	p := New(tickers, logs, holidays)

	days, err := p.PlanBrokerBackfillDays(context.Background(),
		time.Date(2026, 11, 19, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC),
		BroksumPlanOptions{},
	)
	if err != nil {
		t.Fatalf("PlanBrokerBackfillDays error: %v", err)
	}
	// 2026-11-19: BBCA is DONE and GOTO unlisted -> skipped.
	// 2026-11-20: GOTO pending -> included (2 tickers).
	// 2026-11-21..22 weekend, 23 holiday -> skipped.
	// 2026-11-24: pending -> included (2 tickers).
	if len(days) != 2 || days[0].TradeDate.Format("2006-01-02") != "2026-11-20" || days[1].TradeDate.Format("2006-01-02") != "2026-11-24" {
		t.Fatalf("unexpected planned days: %+v", days)
	}
	if len(days[0].Tickers) != 2 {
		t.Fatalf("expected 2 tickers on 2026-11-20, got %v", days[0].Tickers)
	}
}

func TestIsTapeDateEligibleTradingDays(t *testing.T) {
	wib := time.FixedZone("WIB", 7*3600)
	holidays := map[string]struct{}{
		"2026-11-23": {}, // Monday holiday
	}

	// On Tuesday 2026-11-24 (after Mon holiday 2026-11-23), T-1 trading day is Friday 2026-11-20.
	tue := time.Date(2026, 11, 24, 15, 0, 0, 0, wib)
	cases := []struct {
		date string
		now  time.Time
		want bool
	}{
		{"2026-11-24", tue, true},
		{"2026-11-20", tue, true},
		{"2026-11-19", tue, false},
		// Normal Monday 2026-12-01 -> Friday 2026-11-27 would be T-1 if 12-01 is Tue (2026-12-01 is Tuesday -> T-1 is Mon 2026-11-30).
		{"2026-11-30", time.Date(2026, 12, 1, 15, 0, 0, 0, wib), true},
		{"2026-11-27", time.Date(2026, 12, 1, 15, 0, 0, 0, wib), false},
		// Future date is not eligible.
		{"2026-12-02", time.Date(2026, 12, 1, 15, 0, 0, 0, wib), false},
	}

	for _, tc := range cases {
		dt, err := time.Parse("2006-01-02", tc.date)
		if err != nil {
			t.Fatal(err)
		}
		if got := IsTapeDateEligible(dt, tc.now, holidays); got != tc.want {
			t.Errorf("IsTapeDateEligible(%s, %s) = %v, want %v", tc.date, tc.now.Format("2006-01-02"), got, tc.want)
		}
	}
}
