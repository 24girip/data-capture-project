package storage

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"stockbit-capture/internal/domain"
)

type TickerRepo struct {
	pool *pgxpool.Pool
}

func NewTickerRepo(pool *pgxpool.Pool) *TickerRepo {
	return &TickerRepo{pool: pool}
}

func (r *TickerRepo) BulkUpsert(ctx context.Context, tickers []domain.Ticker) (int, error) {
	if len(tickers) == 0 {
		return 0, nil
	}

	batch := &pgx.Batch{}
	const query = `
		INSERT INTO master_tickers (ticker, company_name, is_active, listed_date, updated_at)
		VALUES ($1, $2, $3, $4, NOW())
		ON CONFLICT (ticker) DO UPDATE SET
			company_name = COALESCE(NULLIF(EXCLUDED.company_name, ''), master_tickers.company_name),
			is_active    = EXCLUDED.is_active,
			listed_date  = COALESCE(EXCLUDED.listed_date, master_tickers.listed_date),
			updated_at   = NOW()`

	for _, t := range tickers {
		code := strings.ToUpper(strings.TrimSpace(t.Ticker))
		if code == "" {
			continue
		}
		var listed pgtype.Date
		if t.ListedDate != nil {
			listed = pgtype.Date{Time: *t.ListedDate, Valid: true}
		}
		batch.Queue(query, code, strings.TrimSpace(t.CompanyName), t.IsActive, listed)
	}

	if batch.Len() == 0 {
		return 0, nil
	}

	br := r.pool.SendBatch(ctx, batch)
	defer br.Close()

	for i := 0; i < batch.Len(); i++ {
		if _, err := br.Exec(); err != nil {
			return i, fmt.Errorf("upsert ticker batch item %d: %w", i, err)
		}
	}
	return batch.Len(), nil
}

func (r *TickerRepo) ListActive(ctx context.Context) ([]domain.Ticker, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT ticker, COALESCE(company_name, ''), is_active, listed_date, updated_at
		FROM master_tickers
		WHERE is_active = TRUE
		ORDER BY ticker ASC`)
	if err != nil {
		return nil, fmt.Errorf("query active tickers: %w", err)
	}
	defer rows.Close()

	var result []domain.Ticker
	for rows.Next() {
		t, err := scanTicker(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, t)
	}
	return result, rows.Err()
}

func (r *TickerRepo) CountActive(ctx context.Context) (int64, error) {
	var count int64
	err := r.pool.QueryRow(ctx, `SELECT COUNT(*) FROM master_tickers WHERE is_active = TRUE`).Scan(&count)
	return count, err
}

func (r *TickerRepo) SetActive(ctx context.Context, ticker string, active bool) error {
	code := strings.ToUpper(strings.TrimSpace(ticker))
	if code == "" {
		return nil
	}
	_, err := r.pool.Exec(ctx, `
		UPDATE master_tickers
		SET is_active = $2, updated_at = NOW()
		WHERE ticker = $1`, code, active)
	if err != nil {
		return fmt.Errorf("set ticker %s active=%v: %w", code, active, err)
	}
	return nil
}

func (r *TickerRepo) ListAllCodes(ctx context.Context) (map[string]struct{}, error) {
	rows, err := r.pool.Query(ctx, `SELECT ticker FROM master_tickers`)
	if err != nil {
		return nil, fmt.Errorf("list all ticker codes: %w", err)
	}
	defer rows.Close()

	codes := make(map[string]struct{}, 1024)
	for rows.Next() {
		var code string
		if err := rows.Scan(&code); err != nil {
			return nil, err
		}
		code = strings.ToUpper(strings.TrimSpace(code))
		if code != "" {
			codes[code] = struct{}{}
		}
	}
	return codes, rows.Err()
}

func (r *TickerRepo) List(ctx context.Context, f domain.TickerFilter) ([]domain.Ticker, int64, error) {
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
	if search := strings.TrimSpace(f.Search); search != "" {
		args = append(args, "%"+search+"%")
		ph := fmt.Sprintf("$%d", len(args))
		conds = append(conds, fmt.Sprintf("(ticker ILIKE %s OR COALESCE(company_name, '') ILIKE %s)", ph, ph))
	}
	switch strings.ToUpper(strings.TrimSpace(f.Status)) {
	case "ACTIVE":
		conds = append(conds, "is_active = TRUE")
	case "INACTIVE":
		conds = append(conds, "is_active = FALSE")
	}

	where := ""
	if len(conds) > 0 {
		where = "WHERE " + strings.Join(conds, " AND ")
	}

	var total int64
	countSQL := "SELECT COUNT(*) FROM master_tickers " + where
	if err := r.pool.QueryRow(ctx, countSQL, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count tickers: %w", err)
	}

	var sortCol string
	switch strings.ToLower(strings.TrimSpace(f.SortBy)) {
	case "company_name":
		sortCol = "COALESCE(company_name, '')"
	case "is_active":
		sortCol = "is_active"
	case "listed_date":
		sortCol = "listed_date"
	case "updated_at":
		sortCol = "updated_at"
	default:
		sortCol = "ticker"
	}
	sortDir := "ASC"
	if strings.EqualFold(strings.TrimSpace(f.SortDir), "desc") {
		sortDir = "DESC"
	}

	limitPlaceholder := fmt.Sprintf("$%d", len(args)+1)
	offsetPlaceholder := fmt.Sprintf("$%d", len(args)+2)
	listArgs := append(append([]any(nil), args...), limit, offset)
	listSQL := fmt.Sprintf(`
		SELECT ticker, COALESCE(company_name, ''), is_active, listed_date, updated_at
		FROM master_tickers
		%s
		ORDER BY %s %s NULLS LAST, ticker ASC
		LIMIT %s OFFSET %s`, where, sortCol, sortDir, limitPlaceholder, offsetPlaceholder)

	rows, err := r.pool.Query(ctx, listSQL, listArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("list tickers: %w", err)
	}
	defer rows.Close()

	var items []domain.Ticker
	for rows.Next() {
		t, err := scanTicker(rows)
		if err != nil {
			return nil, 0, err
		}
		items = append(items, t)
	}
	return items, total, rows.Err()
}

func scanTicker(row pgx.Row) (domain.Ticker, error) {
	var t domain.Ticker
	var listed pgtype.Date
	if err := row.Scan(&t.Ticker, &t.CompanyName, &t.IsActive, &listed, &t.UpdatedAt); err != nil {
		return domain.Ticker{}, err
	}
	if listed.Valid {
		tm := listed.Time
		t.ListedDate = &tm
	}
	return t, nil
}

// LoadTickersFromFile parses CSV or JSON ticker files into domain.Ticker slices.
func LoadTickersFromFile(path string) ([]domain.Ticker, error) {
	ext := strings.ToLower(filepath.Ext(path))
	switch ext {
	case ".csv":
		return loadTickersCSV(path)
	case ".json":
		return loadTickersJSON(path)
	default:
		return nil, fmt.Errorf("unsupported file extension %q (expected .csv or .json)", ext)
	}
}

func loadTickersCSV(path string) ([]domain.Ticker, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open csv: %w", err)
	}
	defer f.Close()

	r := csv.NewReader(f)
	r.FieldsPerRecord = -1
	r.TrimLeadingSpace = true

	header, err := r.Read()
	if err != nil {
		return nil, fmt.Errorf("read csv header: %w", err)
	}

	colIdx := map[string]int{}
	for i, col := range header {
		colIdx[strings.ToLower(strings.TrimSpace(strings.TrimPrefix(col, "\ufeff")))] = i
	}

	// Support headerless single-column or standard named headers.
	hasHeader := false
	for _, key := range []string{"ticker", "code", "symbol", "company_name", "name"} {
		if _, ok := colIdx[key]; ok {
			hasHeader = true
			break
		}
	}

	var out []domain.Ticker
	parseRow := func(rec []string) error {
		get := func(keys ...string) string {
			for _, k := range keys {
				if idx, ok := colIdx[k]; ok && idx < len(rec) {
					return strings.TrimSpace(rec[idx])
				}
			}
			return ""
		}

		var code, name, activeStr, listedStr string
		if hasHeader {
			code = get("ticker", "code", "symbol")
			name = get("company_name", "name", "company")
			activeStr = get("is_active", "active")
			listedStr = get("listed_date", "listing_date")
		} else {
			if len(rec) > 0 {
				code = strings.TrimSpace(rec[0])
			}
			if len(rec) > 1 {
				name = strings.TrimSpace(rec[1])
			}
			if len(rec) > 2 {
				activeStr = strings.TrimSpace(rec[2])
			}
			if len(rec) > 3 {
				listedStr = strings.TrimSpace(rec[3])
			}
		}

		code = strings.ToUpper(code)
		if code == "" {
			return nil
		}

		isActive := true
		if activeStr != "" {
			b, err := strconv.ParseBool(activeStr)
			if err != nil {
				return fmt.Errorf("ticker %s invalid is_active %q: %w", code, activeStr, err)
			}
			isActive = b
		}

		var listedPtr *time.Time
		if listedStr != "" {
			dt, err := time.Parse("2006-01-02", listedStr)
			if err != nil {
				return fmt.Errorf("ticker %s invalid listed_date %q: %w", code, listedStr, err)
			}
			listedPtr = &dt
		}

		out = append(out, domain.Ticker{
			Ticker:      code,
			CompanyName: name,
			IsActive:    isActive,
			ListedDate:  listedPtr,
		})
		return nil
	}

	if !hasHeader {
		if err := parseRow(header); err != nil {
			return nil, err
		}
	}

	for {
		rec, err := r.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read csv row: %w", err)
		}
		if err := parseRow(rec); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func loadTickersJSON(path string) ([]domain.Ticker, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read json: %w", err)
	}

	type rawTicker struct {
		Ticker      string `json:"ticker"`
		Symbol      string `json:"symbol"`
		Code        string `json:"code"`
		CompanyName string `json:"company_name"`
		Name        string `json:"name"`
		IsActive    *bool  `json:"is_active"`
		ListedDate  string `json:"listed_date"`
	}

	var rows []rawTicker
	if err := json.Unmarshal(raw, &rows); err != nil {
		var wrapped struct {
			Data []rawTicker `json:"data"`
		}
		if err2 := json.Unmarshal(raw, &wrapped); err2 != nil {
			return nil, fmt.Errorf("unmarshal json tickers: %w", err)
		}
		rows = wrapped.Data
	}

	var out []domain.Ticker
	for _, rt := range rows {
		code := firstNonEmpty(rt.Ticker, rt.Symbol, rt.Code)
		code = strings.ToUpper(strings.TrimSpace(code))
		if code == "" {
			continue
		}
		active := true
		if rt.IsActive != nil {
			active = *rt.IsActive
		}
		var listedPtr *time.Time
		if s := strings.TrimSpace(rt.ListedDate); s != "" {
			dt, err := time.Parse("2006-01-02", s)
			if err != nil {
				return nil, fmt.Errorf("ticker %s invalid listed_date %q: %w", code, s, err)
			}
			listedPtr = &dt
		}
		out = append(out, domain.Ticker{
			Ticker:      code,
			CompanyName: strings.TrimSpace(firstNonEmpty(rt.CompanyName, rt.Name)),
			IsActive:    active,
			ListedDate:  listedPtr,
		})
	}
	return out, nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
