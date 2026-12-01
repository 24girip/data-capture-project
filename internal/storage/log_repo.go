package storage

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"stockbit-capture/internal/domain"
)

type LogRepo struct {
	pool *pgxpool.Pool
}

func NewLogRepo(pool *pgxpool.Pool) *LogRepo {
	return &LogRepo{pool: pool}
}

func CheckpointKey(tradeDate time.Time, ticker string) string {
	return tradeDate.Format("2006-01-02") + "|" + strings.ToUpper(strings.TrimSpace(ticker))
}

func (r *LogRepo) GetDoneKeys(ctx context.Context, dataType string, from, to time.Time, nonZeroOnly bool) (map[string]struct{}, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT trade_date, ticker
		FROM etl_capture_logs
		WHERE data_type = $1
		  AND status = 'DONE'
		  AND trade_date BETWEEN $2 AND $3
		  AND (NOT $4 OR row_count > 0)`,
		dataType, from, to, nonZeroOnly)
	if err != nil {
		return nil, fmt.Errorf("query done capture logs: %w", err)
	}
	defer rows.Close()

	done := make(map[string]struct{})
	for rows.Next() {
		var dt time.Time
		var ticker string
		if err := rows.Scan(&dt, &ticker); err != nil {
			return nil, err
		}
		done[CheckpointKey(dt, ticker)] = struct{}{}
	}
	return done, rows.Err()
}

func (r *LogRepo) UpsertPendingBatch(ctx context.Context, jobs []domain.CaptureJob) error {
	if len(jobs) == 0 {
		return nil
	}
	const chunkSize = 5000
	const query = `
		INSERT INTO etl_capture_logs (trade_date, ticker, data_type, status, updated_at)
		SELECT td, tk, dt, 'PENDING', NOW()
		FROM UNNEST($1::date[], $2::text[], $3::text[]) AS t(td, tk, dt)
		ON CONFLICT (trade_date, ticker, data_type) DO NOTHING`

	for start := 0; start < len(jobs); start += chunkSize {
		end := start + chunkSize
		if end > len(jobs) {
			end = len(jobs)
		}
		chunk := jobs[start:end]
		dates := make([]string, len(chunk))
		tickers := make([]string, len(chunk))
		types := make([]string, len(chunk))
		for i, j := range chunk {
			dates[i] = j.TradeDate.Format("2006-01-02")
			tickers[i] = strings.ToUpper(strings.TrimSpace(j.Ticker))
			types[i] = j.DataType
		}
		if _, err := r.pool.Exec(ctx, query, dates, tickers, types); err != nil {
			return fmt.Errorf("upsert pending etl_capture_logs chunk [%d:%d]: %w", start, end, err)
		}
	}
	return nil
}

func (r *LogRepo) MarkDoneBatch(ctx context.Context, tradeDate time.Time, dataType string, tickerRowCounts map[string]int) error {
	if len(tickerRowCounts) == 0 {
		return nil
	}
	type item struct {
		ticker string
		rows   int32
	}
	items := make([]item, 0, len(tickerRowCounts))
	for tkr, cnt := range tickerRowCounts {
		code := strings.ToUpper(strings.TrimSpace(tkr))
		if code == "" {
			continue
		}
		items = append(items, item{ticker: code, rows: int32(cnt)})
	}
	if len(items) == 0 {
		return nil
	}

	const chunkSize = 5000
	const query = `
		INSERT INTO etl_capture_logs (trade_date, ticker, data_type, status, attempt_count, row_count, error_message, captured_at, updated_at)
		SELECT $1::date, tk, $2, 'DONE', 1, rc, NULL, NOW(), NOW()
		FROM UNNEST($3::text[], $4::int[]) AS t(tk, rc)
		ON CONFLICT (trade_date, ticker, data_type) DO UPDATE SET
			status        = 'DONE',
			attempt_count = GREATEST(etl_capture_logs.attempt_count, 1),
			row_count     = EXCLUDED.row_count,
			error_message = NULL,
			captured_at   = NOW(),
			updated_at    = NOW()`

	dateStr := tradeDate.Format("2006-01-02")
	for start := 0; start < len(items); start += chunkSize {
		end := start + chunkSize
		if end > len(items) {
			end = len(items)
		}
		chunk := items[start:end]
		tickers := make([]string, len(chunk))
		counts := make([]int32, len(chunk))
		for i, it := range chunk {
			tickers[i] = it.ticker
			counts[i] = it.rows
		}
		if _, err := r.pool.Exec(ctx, query, dateStr, dataType, tickers, counts); err != nil {
			return fmt.Errorf("mark done batch chunk [%d:%d]: %w", start, end, err)
		}
	}
	return nil
}

func (r *LogRepo) ListFailed(ctx context.Context, dataType string, tradeDate *time.Time) ([]domain.CaptureJob, error) {
	var (
		rows pgx.Rows
		err  error
	)
	if tradeDate != nil {
		rows, err = r.pool.Query(ctx, `
			SELECT trade_date, ticker, data_type, attempt_count
			FROM etl_capture_logs
			WHERE data_type = $1 AND status = 'FAILED' AND trade_date = $2
			ORDER BY trade_date ASC, ticker ASC`,
			dataType, *tradeDate)
	} else {
		rows, err = r.pool.Query(ctx, `
			SELECT trade_date, ticker, data_type, attempt_count
			FROM etl_capture_logs
			WHERE data_type = $1 AND status = 'FAILED'
			ORDER BY trade_date ASC, ticker ASC`,
			dataType)
	}
	if err != nil {
		return nil, fmt.Errorf("list failed etl_capture_logs: %w", err)
	}
	defer rows.Close()

	var jobs []domain.CaptureJob
	for rows.Next() {
		var j domain.CaptureJob
		if err := rows.Scan(&j.TradeDate, &j.Ticker, &j.DataType, &j.AttemptCount); err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

func (r *LogRepo) MarkFailed(ctx context.Context, tradeDate time.Time, ticker, dataType, errMsg string) error {
	_, err := r.pool.Exec(ctx, `
		INSERT INTO etl_capture_logs (trade_date, ticker, data_type, status, attempt_count, error_message, updated_at)
		VALUES ($1, $2, $3, 'FAILED', 1, $4, NOW())
		ON CONFLICT (trade_date, ticker, data_type) DO UPDATE SET
			status        = 'FAILED',
			attempt_count = etl_capture_logs.attempt_count + 1,
			error_message = EXCLUDED.error_message,
			updated_at    = NOW()`,
		tradeDate, strings.ToUpper(strings.TrimSpace(ticker)), dataType, errMsg)
	if err != nil {
		return fmt.Errorf("mark capture_log failed: %w", err)
	}
	return nil
}

func (r *LogRepo) MarkDone(ctx context.Context, tradeDate time.Time, ticker, dataType string, rowCount, attempts int) error {
	if attempts < 1 {
		attempts = 1
	}
	_, err := r.pool.Exec(ctx, `
		INSERT INTO etl_capture_logs (trade_date, ticker, data_type, status, attempt_count, row_count, error_message, captured_at, updated_at)
		VALUES ($1, $2, $3, 'DONE', $4, $5, NULL, NOW(), NOW())
		ON CONFLICT (trade_date, ticker, data_type) DO UPDATE SET
			status        = 'DONE',
			attempt_count = GREATEST(etl_capture_logs.attempt_count, EXCLUDED.attempt_count),
			row_count     = EXCLUDED.row_count,
			error_message = NULL,
			captured_at   = NOW(),
			updated_at    = NOW()`,
		tradeDate, strings.ToUpper(strings.TrimSpace(ticker)), dataType, attempts, rowCount)
	if err != nil {
		return fmt.Errorf("mark capture_log done: %w", err)
	}
	return nil
}

func (r *LogRepo) GetDashboardStats(ctx context.Context) (domain.DashboardStats, error) {
	var st domain.DashboardStats

	if err := r.pool.QueryRow(ctx, `SELECT COUNT(*) FROM dim_tickers WHERE is_active = TRUE`).Scan(&st.ActiveTickers); err != nil {
		return st, fmt.Errorf("count active tickers: %w", err)
	}

	if err := r.pool.QueryRow(ctx, `SELECT COUNT(*) FROM fact_broker_summaries`).Scan(&st.TotalBroksumRows); err != nil {
		return st, fmt.Errorf("count fact_broker_summaries: %w", err)
	}

	var latestOB pgtype.Timestamptz
	if err := r.pool.QueryRow(ctx, `SELECT MAX(captured_at) FROM fact_orderbook_snapshots`).Scan(&latestOB); err != nil {
		return st, fmt.Errorf("max orderbook captured_at: %w", err)
	}
	if latestOB.Valid {
		t := latestOB.Time
		st.LatestOrderBookAt = &t
	}

	var latestDate pgtype.Date
	if err := r.pool.QueryRow(ctx, `SELECT MAX(trade_date) FROM etl_capture_logs WHERE data_type = 'BROKSUM'`).Scan(&latestDate); err != nil {
		return st, fmt.Errorf("max etl_capture_logs date: %w", err)
	}
	if latestDate.Valid {
		st.LatestDate = latestDate.Time.Format("2006-01-02")
		err := r.pool.QueryRow(ctx, `
			SELECT
				COUNT(*) FILTER (WHERE status = 'DONE'),
				COUNT(*) FILTER (WHERE status = 'PENDING'),
				COUNT(*) FILTER (WHERE status = 'FAILED')
			FROM etl_capture_logs
			WHERE trade_date = $1 AND data_type = 'BROKSUM'`, latestDate.Time).
			Scan(&st.LatestDone, &st.LatestPending, &st.LatestFailed)
		if err != nil {
			return st, fmt.Errorf("count latest date statuses: %w", err)
		}
	}
	return st, nil
}

func (r *LogRepo) GetRecentDateProgress(ctx context.Context, limit int) ([]domain.DateProgress, error) {
	if limit <= 0 {
		limit = 10
	}
	rows, err := r.pool.Query(ctx, `
		SELECT
			trade_date,
			data_type,
			COUNT(*) AS total,
			COUNT(*) FILTER (WHERE status = 'DONE') AS done_cnt,
			COUNT(*) FILTER (WHERE status = 'PENDING') AS pending_cnt,
			COUNT(*) FILTER (WHERE status = 'FAILED') AS failed_cnt
		FROM etl_capture_logs
		GROUP BY trade_date, data_type
		ORDER BY trade_date DESC, data_type ASC
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("query recent date progress: %w", err)
	}
	defer rows.Close()

	var out []domain.DateProgress
	for rows.Next() {
		var p domain.DateProgress
		if err := rows.Scan(&p.TradeDate, &p.DataType, &p.Total, &p.Done, &p.Pending, &p.Failed); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (r *LogRepo) QueryLogs(ctx context.Context, f domain.LogFilter) ([]domain.CaptureLog, int64, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = 50
	}
	offset := f.Offset
	if offset < 0 {
		offset = 0
	}

	var conds []string
	var args []any
	addCond := func(expr string, val any) {
		args = append(args, val)
		conds = append(conds, fmt.Sprintf(expr, len(args)))
	}

	if dt := strings.TrimSpace(f.TradeDate); dt != "" {
		addCond("trade_date = $%d", dt)
	}
	if typ := strings.ToUpper(strings.TrimSpace(f.DataType)); typ != "" && typ != "ALL" {
		addCond("data_type = $%d", typ)
	}
	if st := strings.ToUpper(strings.TrimSpace(f.Status)); st != "" && st != "ALL" {
		addCond("status = $%d", st)
	}
	if tk := strings.ToUpper(strings.TrimSpace(f.Ticker)); tk != "" {
		addCond("ticker ILIKE $%d", "%"+tk+"%")
	}
	switch strings.ToUpper(strings.TrimSpace(f.RowFilter)) {
	case "NON_ZERO":
		conds = append(conds, "row_count > 0")
	case "ZERO":
		conds = append(conds, "row_count = 0")
	}

	where := ""
	if len(conds) > 0 {
		where = "WHERE " + strings.Join(conds, " AND ")
	}

	var total int64
	if err := r.pool.QueryRow(ctx, "SELECT COUNT(*) FROM etl_capture_logs "+where, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count etl_capture_logs: %w", err)
	}

	var sortCol string
	switch strings.ToLower(strings.TrimSpace(f.SortBy)) {
	case "ticker":
		sortCol = "ticker"
	case "data_type":
		sortCol = "data_type"
	case "status":
		sortCol = "status"
	case "attempt_count":
		sortCol = "attempt_count"
	case "row_count":
		sortCol = "row_count"
	case "captured_at":
		sortCol = "captured_at"
	case "updated_at":
		sortCol = "updated_at"
	default:
		sortCol = "trade_date"
	}
	sortDir := "DESC"
	if strings.EqualFold(strings.TrimSpace(f.SortDir), "asc") {
		sortDir = "ASC"
	}

	limitPH := fmt.Sprintf("$%d", len(args)+1)
	offsetPH := fmt.Sprintf("$%d", len(args)+2)
	listArgs := append(append([]any(nil), args...), limit, offset)

	query := fmt.Sprintf(`
		SELECT trade_date, ticker, data_type, status, attempt_count, row_count, COALESCE(error_message, ''), captured_at, updated_at
		FROM etl_capture_logs
		%s
		ORDER BY %s %s NULLS LAST, updated_at DESC, ticker ASC
		LIMIT %s OFFSET %s`, where, sortCol, sortDir, limitPH, offsetPH)

	rows, err := r.pool.Query(ctx, query, listArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("query etl_capture_logs: %w", err)
	}
	defer rows.Close()

	var out []domain.CaptureLog
	for rows.Next() {
		var l domain.CaptureLog
		var captured pgtype.Timestamptz
		if err := rows.Scan(&l.TradeDate, &l.Ticker, &l.DataType, &l.Status, &l.AttemptCount, &l.RowCount, &l.ErrorMessage, &captured, &l.UpdatedAt); err != nil {
			return nil, 0, err
		}
		if captured.Valid {
			t := captured.Time
			l.CapturedAt = &t
		}
		out = append(out, l)
	}
	return out, total, rows.Err()
}
