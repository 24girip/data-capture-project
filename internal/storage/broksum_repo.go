package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"

	"stockbit-capture/internal/domain"
)

type BroksumResult struct {
	Job          domain.CaptureJob
	Rows         []domain.BrokerSummary
	AttemptCount int
}

type BroksumRepo struct {
	pool *pgxpool.Pool
}

func NewBroksumRepo(pool *pgxpool.Pool) *BroksumRepo {
	return &BroksumRepo{pool: pool}
}

// SaveBatch writes normalized BrokerSummary rows and updates etl_capture_logs to DONE
// in one PostgreSQL transaction. Zero-trade stocks still update etl_capture_logs with row_count = 0.
func (r *BroksumRepo) SaveBatch(ctx context.Context, items []BroksumResult) error {
	if len(items) == 0 {
		return nil
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin broksum batch tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	batch := &pgx.Batch{}
	const upsertSQL = `
		INSERT INTO fact_broker_summaries (
			trade_date, ticker, broker_code, side, broker_type,
			lot, gross_shares, value, gross_value, avg_price, freq,
			transaction_type, market_board, investor_type
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
		ON CONFLICT (trade_date, ticker, broker_code, side, transaction_type, market_board, investor_type)
		DO UPDATE SET
			broker_type  = EXCLUDED.broker_type,
			lot          = EXCLUDED.lot,
			gross_shares = CASE WHEN EXCLUDED.gross_shares > 0 THEN EXCLUDED.gross_shares ELSE fact_broker_summaries.gross_shares END,
			value        = EXCLUDED.value,
			gross_value  = CASE WHEN EXCLUDED.gross_value > 0 THEN EXCLUDED.gross_value ELSE fact_broker_summaries.gross_value END,
			avg_price    = EXCLUDED.avg_price,
			freq         = CASE WHEN EXCLUDED.freq > 0 THEN EXCLUDED.freq ELSE fact_broker_summaries.freq END`

	const logDoneSQL = `
		INSERT INTO etl_capture_logs (trade_date, ticker, data_type, status, attempt_count, row_count, error_message, captured_at, updated_at)
		VALUES ($1, $2, 'BROKSUM', 'DONE', $3, $4, NULL, NOW(), NOW())
		ON CONFLICT (trade_date, ticker, data_type) DO UPDATE SET
			status        = 'DONE',
			attempt_count = GREATEST(etl_capture_logs.attempt_count, EXCLUDED.attempt_count),
			row_count     = EXCLUDED.row_count,
			error_message = NULL,
			captured_at   = NOW(),
			updated_at    = NOW()`

	for _, item := range items {
		for _, row := range item.Rows {
			valNum, err := toPGNumeric(row.Value)
			if err != nil {
				return err
			}
			grossValNum, err := toPGNumeric(row.GrossValue)
			if err != nil {
				return err
			}
			avgNum, err := toPGNumeric(row.AvgPrice)
			if err != nil {
				return err
			}
			batch.Queue(upsertSQL,
				row.TradeDate, row.Ticker, row.BrokerCode, row.Side, row.BrokerType,
				row.Lot, row.GrossShares, valNum, grossValNum, avgNum, row.Freq,
				row.TransactionType, row.MarketBoard, row.InvestorType,
			)
		}

		attempts := item.AttemptCount
		if attempts < 1 {
			attempts = 1
		}
		batch.Queue(logDoneSQL,
			item.Job.TradeDate,
			strings.ToUpper(strings.TrimSpace(item.Job.Ticker)),
			attempts,
			len(item.Rows),
		)
	}

	br := tx.SendBatch(ctx, batch)
	for i := 0; i < batch.Len(); i++ {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			return fmt.Errorf("execute broksum batch statement %d: %w", i, err)
		}
	}
	if err := br.Close(); err != nil {
		return fmt.Errorf("close broksum batch: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit broksum batch tx: %w", err)
	}
	return nil
}

// SaveRows bulk-upserts BrokerSummary rows via PostgreSQL UNNEST without touching etl_capture_logs.
// Existing non-zero gross_shares, gross_value, and freq are preserved if excluded values are 0.
func (r *BroksumRepo) SaveRows(ctx context.Context, rows []domain.BrokerSummary) error {
	if len(rows) == 0 {
		return nil
	}

	// Deduplicate by composite PK so ON CONFLICT DO UPDATE never hits the same key twice in one statement.
	dedup := make([]domain.BrokerSummary, 0, len(rows))
	idxByKey := make(map[string]int, len(rows))
	for _, row := range rows {
		key := fmt.Sprintf("%s|%s|%s|%s|%s|%s|%s",
			row.TradeDate.Format("2006-01-02"),
			row.Ticker,
			row.BrokerCode,
			row.Side,
			row.TransactionType,
			row.MarketBoard,
			row.InvestorType,
		)
		if idx, exists := idxByKey[key]; exists {
			dedup[idx] = row
			continue
		}
		idxByKey[key] = len(dedup)
		dedup = append(dedup, row)
	}

	const chunkSize = 2000
	const query = `
		INSERT INTO fact_broker_summaries (
			trade_date, ticker, broker_code, side, broker_type,
			lot, gross_shares, value, gross_value, avg_price, freq,
			transaction_type, market_board, investor_type
		)
		SELECT
			td, tk, bc, sd, bt, lt, gs, vl, gv, ap, fr, tt, mb, it
		FROM UNNEST(
			$1::date[], $2::text[], $3::text[], $4::text[], $5::text[],
			$6::bigint[], $7::bigint[], $8::numeric[], $9::numeric[], $10::numeric[], $11::int[],
			$12::text[], $13::text[], $14::text[]
		) AS t(td, tk, bc, sd, bt, lt, gs, vl, gv, ap, fr, tt, mb, it)
		ON CONFLICT (trade_date, ticker, broker_code, side, transaction_type, market_board, investor_type)
		DO UPDATE SET
			broker_type  = EXCLUDED.broker_type,
			lot          = EXCLUDED.lot,
			gross_shares = CASE WHEN EXCLUDED.gross_shares > 0 THEN EXCLUDED.gross_shares ELSE fact_broker_summaries.gross_shares END,
			value        = EXCLUDED.value,
			gross_value  = CASE WHEN EXCLUDED.gross_value > 0 THEN EXCLUDED.gross_value ELSE fact_broker_summaries.gross_value END,
			avg_price    = EXCLUDED.avg_price,
			freq         = CASE WHEN EXCLUDED.freq > 0 THEN EXCLUDED.freq ELSE fact_broker_summaries.freq END`

	for start := 0; start < len(dedup); start += chunkSize {
		end := start + chunkSize
		if end > len(dedup) {
			end = len(dedup)
		}
		chunk := dedup[start:end]
		n := len(chunk)

		dates := make([]string, n)
		tickers := make([]string, n)
		brokers := make([]string, n)
		sides := make([]string, n)
		brokerTypes := make([]string, n)
		lots := make([]int64, n)
		grossShares := make([]int64, n)
		values := make([]string, n)
		grossValues := make([]string, n)
		avgPrices := make([]string, n)
		freqs := make([]int32, n)
		txTypes := make([]string, n)
		boards := make([]string, n)
		investors := make([]string, n)

		for i, row := range chunk {
			dates[i] = row.TradeDate.Format("2006-01-02")
			tickers[i] = row.Ticker
			brokers[i] = row.BrokerCode
			sides[i] = row.Side
			brokerTypes[i] = row.BrokerType
			lots[i] = row.Lot
			grossShares[i] = row.GrossShares
			values[i] = row.Value.String()
			grossValues[i] = row.GrossValue.String()
			avgPrices[i] = row.AvgPrice.String()
			freqs[i] = int32(row.Freq)
			txTypes[i] = row.TransactionType
			boards[i] = row.MarketBoard
			investors[i] = row.InvestorType
		}

		if _, err := r.pool.Exec(ctx, query,
			dates, tickers, brokers, sides, brokerTypes,
			lots, grossShares, values, grossValues, avgPrices, freqs,
			txTypes, boards, investors,
		); err != nil {
			return fmt.Errorf("save broksum rows chunk [%d:%d]: %w", start, end, err)
		}
	}
	return nil
}

func (r *BroksumRepo) GetByTickerAndDate(ctx context.Context, ticker, tradeDate string) ([]domain.BrokerSummary, []domain.BrokerSummary, error) {
	return r.QueryBroksum(ctx, domain.BroksumFilter{
		Ticker:    ticker,
		TradeDate: tradeDate,
		SortBy:    "value",
		SortDir:   "desc",
	})
}

func (r *BroksumRepo) QueryBroksum(ctx context.Context, f domain.BroksumFilter) ([]domain.BrokerSummary, []domain.BrokerSummary, error) {
	tkr := strings.ToUpper(strings.TrimSpace(f.Ticker))
	td := strings.TrimSpace(f.TradeDate)
	if tkr == "" || td == "" {
		return nil, nil, nil
	}

	conds := []string{"fact_broker_summaries.ticker = $1", "fact_broker_summaries.trade_date = $2"}
	args := []any{tkr, td}
	addCond := func(expr string, val any) {
		args = append(args, val)
		conds = append(conds, fmt.Sprintf(expr, len(args)))
	}

	if bt := strings.TrimSpace(f.BrokerType); bt != "" && !strings.EqualFold(bt, "ALL") {
		addCond("LOWER(COALESCE(fact_broker_summaries.broker_type, '')) = LOWER($%d)", bt)
	}
	if bc := strings.ToUpper(strings.TrimSpace(f.BrokerCode)); bc != "" {
		addCond("fact_broker_summaries.broker_code ILIKE $%d", "%"+bc+"%")
	}
	if side := strings.ToUpper(strings.TrimSpace(f.Side)); side == domain.SideBuy || side == domain.SideSell {
		addCond("fact_broker_summaries.side = $%d", side)
	}

	var sortCol string
	switch strings.ToLower(strings.TrimSpace(f.SortBy)) {
	case "lot":
		sortCol = "fact_broker_summaries.lot"
	case "gross_value":
		sortCol = "COALESCE(fact_broker_summaries.gross_value, 0)"
	case "avg_price":
		sortCol = "fact_broker_summaries.avg_price"
	case "freq":
		sortCol = "COALESCE(fact_broker_summaries.freq, 0)"
	case "broker_code":
		sortCol = "fact_broker_summaries.broker_code"
	case "broker_type":
		sortCol = "COALESCE(fact_broker_summaries.broker_type, '')"
	default:
		sortCol = "fact_broker_summaries.value"
	}

	sortDir := "DESC"
	if strings.EqualFold(strings.TrimSpace(f.SortDir), "asc") {
		sortDir = "ASC"
	}

	// Alias text casts so ORDER BY references numeric columns rather than output text aliases.
	query := fmt.Sprintf(`
		SELECT
			fact_broker_summaries.trade_date,
			fact_broker_summaries.ticker,
			fact_broker_summaries.broker_code,
			fact_broker_summaries.side,
			COALESCE(fact_broker_summaries.broker_type, ''),
			fact_broker_summaries.lot,
			COALESCE(fact_broker_summaries.gross_shares, 0),
			fact_broker_summaries.value::text AS value_text,
			COALESCE(fact_broker_summaries.gross_value, 0)::text AS gross_value_text,
			fact_broker_summaries.avg_price::text AS avg_price_text,
			COALESCE(fact_broker_summaries.freq, 0),
			fact_broker_summaries.transaction_type,
			fact_broker_summaries.market_board,
			fact_broker_summaries.investor_type,
			fact_broker_summaries.created_at
		FROM fact_broker_summaries
		WHERE %s
		ORDER BY %s %s, fact_broker_summaries.value DESC, fact_broker_summaries.lot DESC, fact_broker_summaries.broker_code ASC`,
		strings.Join(conds, " AND "), sortCol, sortDir)

	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, nil, fmt.Errorf("query fact_broker_summaries: %w", err)
	}
	defer rows.Close()

	var buys, sells []domain.BrokerSummary
	for rows.Next() {
		var bs domain.BrokerSummary
		var valStr, grossValStr, avgStr string
		if err := rows.Scan(
			&bs.TradeDate, &bs.Ticker, &bs.BrokerCode, &bs.Side, &bs.BrokerType,
			&bs.Lot, &bs.GrossShares, &valStr, &grossValStr,
			&avgStr, &bs.Freq, &bs.TransactionType, &bs.MarketBoard, &bs.InvestorType, &bs.CreatedAt,
		); err != nil {
			return nil, nil, err
		}
		bs.Value, _ = decimal.NewFromString(valStr)
		bs.GrossValue, _ = decimal.NewFromString(grossValStr)
		bs.AvgPrice, _ = decimal.NewFromString(avgStr)

		if bs.Side == domain.SideBuy {
			buys = append(buys, bs)
		} else {
			sells = append(sells, bs)
		}
	}
	return buys, sells, rows.Err()
}

func (r *BroksumRepo) GetAvailableDates(ctx context.Context, ticker string, limit int) ([]string, error) {
	if limit <= 0 {
		limit = 30
	}
	tkr := strings.ToUpper(strings.TrimSpace(ticker))

	var (
		rows pgx.Rows
		err  error
	)
	if tkr != "" {
		rows, err = r.pool.Query(ctx, `
			SELECT DISTINCT trade_date
			FROM fact_broker_summaries
			WHERE ticker = $1
			ORDER BY trade_date DESC
			LIMIT $2`, tkr, limit)
	} else {
		rows, err = r.pool.Query(ctx, `
			SELECT DISTINCT trade_date
			FROM fact_broker_summaries
			ORDER BY trade_date DESC
			LIMIT $1`, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("query available broksum dates: %w", err)
	}
	defer rows.Close()

	var dates []string
	for rows.Next() {
		var td time.Time
		if err := rows.Scan(&td); err != nil {
			return nil, err
		}
		dates = append(dates, td.Format("2006-01-02"))
	}
	return dates, rows.Err()
}

func (r *BroksumRepo) GetMarketOverview(ctx context.Context, topLimit int) (domain.MarketBroksumOverview, error) {
	if topLimit <= 0 {
		topLimit = 6
	}
	var out domain.MarketBroksumOverview

	var latest pgtype.Date
	if err := r.pool.QueryRow(ctx, `SELECT MAX(trade_date) FROM fact_broker_summaries`).Scan(&latest); err != nil {
		return out, fmt.Errorf("max broksum trade_date: %w", err)
	}
	if !latest.Valid {
		return out, nil
	}
	td := latest.Time
	out.TradeDate = td.Format("2006-01-02")

	var buyStr, sellStr, foreignStr string
	err := r.pool.QueryRow(ctx, `
		SELECT
			COUNT(DISTINCT ticker),
			COALESCE(SUM(value) FILTER (WHERE side = 'BUY'), 0)::text,
			COALESCE(SUM(value) FILTER (WHERE side = 'SELL'), 0)::text,
			COALESCE(SUM(lot) FILTER (WHERE side = 'BUY'), 0),
			(COALESCE(SUM(value) FILTER (WHERE side = 'BUY' AND broker_type = 'Asing'), 0)
			 - COALESCE(SUM(value) FILTER (WHERE side = 'SELL' AND broker_type = 'Asing'), 0))::text
		FROM fact_broker_summaries
		WHERE trade_date = $1`, td).
		Scan(&out.TickersCovered, &buyStr, &sellStr, &out.TotalBuyLot, &foreignStr)
	if err != nil {
		return out, fmt.Errorf("query broksum overview totals: %w", err)
	}
	out.TotalBuyValue, _ = decimal.NewFromString(buyStr)
	out.TotalSellValue, _ = decimal.NewFromString(sellStr)
	out.ForeignNetValue, _ = decimal.NewFromString(foreignStr)

	foreignExpr := `(COALESCE(SUM(b.value) FILTER (WHERE b.side = 'BUY' AND b.broker_type = 'Asing'), 0) - COALESCE(SUM(b.value) FILTER (WHERE b.side = 'SELL' AND b.broker_type = 'Asing'), 0))`

	out.TopActive, err = r.queryMarketFlows(ctx, td, "", "COALESCE(SUM(b.value) FILTER (WHERE b.side = 'BUY'), 0) DESC, b.ticker ASC", topLimit)
	if err != nil {
		return out, err
	}
	out.TopForeignBuy, err = r.queryMarketFlows(ctx, td, "HAVING "+foreignExpr+" > 0", foreignExpr+" DESC, b.ticker ASC", 4)
	if err != nil {
		return out, err
	}
	out.TopForeignSell, err = r.queryMarketFlows(ctx, td, "HAVING "+foreignExpr+" < 0", foreignExpr+" ASC, b.ticker ASC", 4)
	if err != nil {
		return out, err
	}
	return out, nil
}

func (r *BroksumRepo) queryMarketFlows(ctx context.Context, td time.Time, havingClause, orderExpr string, limit int) ([]domain.TickerFlowSummary, error) {
	q := fmt.Sprintf(`
		SELECT
			b.ticker,
			COALESCE(m.company_name, ''),
			COALESCE(SUM(b.value) FILTER (WHERE b.side = 'BUY'), 0)::text,
			COALESCE(SUM(b.value) FILTER (WHERE b.side = 'SELL'), 0)::text,
			COALESCE(SUM(b.lot) FILTER (WHERE b.side = 'BUY'), 0),
			(COALESCE(SUM(b.value) FILTER (WHERE b.side = 'BUY' AND b.broker_type = 'Asing'), 0)
			 - COALESCE(SUM(b.value) FILTER (WHERE b.side = 'SELL' AND b.broker_type = 'Asing'), 0))::text,
			COALESCE((SELECT bs.broker_code FROM fact_broker_summaries bs WHERE bs.trade_date = $1 AND bs.ticker = b.ticker AND bs.side = 'BUY' ORDER BY bs.value DESC, bs.lot DESC LIMIT 1), ''),
			COALESCE((SELECT bs.broker_code FROM fact_broker_summaries bs WHERE bs.trade_date = $1 AND bs.ticker = b.ticker AND bs.side = 'SELL' ORDER BY bs.value DESC, bs.lot DESC LIMIT 1), ''),
			COUNT(DISTINCT b.broker_code)
		FROM fact_broker_summaries b
		LEFT JOIN dim_tickers m ON m.ticker = b.ticker
		WHERE b.trade_date = $1
		GROUP BY b.ticker, m.company_name
		%s
		ORDER BY %s
		LIMIT $2`, havingClause, orderExpr)

	rows, err := r.pool.Query(ctx, q, td, limit)
	if err != nil {
		return nil, fmt.Errorf("query market flows: %w", err)
	}
	defer rows.Close()

	dateStr := td.Format("2006-01-02")
	var items []domain.TickerFlowSummary
	for rows.Next() {
		var it domain.TickerFlowSummary
		var buyStr, sellStr, foreignStr string
		if err := rows.Scan(
			&it.Ticker, &it.CompanyName, &buyStr, &sellStr, &it.BuyLot,
			&foreignStr, &it.TopBuyer, &it.TopSeller, &it.BrokerCount,
		); err != nil {
			return nil, err
		}
		it.TradeDate = dateStr
		it.BuyValue, _ = decimal.NewFromString(buyStr)
		it.SellValue, _ = decimal.NewFromString(sellStr)
		it.ForeignNet, _ = decimal.NewFromString(foreignStr)
		items = append(items, it)
	}
	return items, rows.Err()
}

func (r *BroksumRepo) GetEmitterTrend(ctx context.Context, ticker string, random bool, excludeTicker string) (*domain.EmitterTrend, error) {
	tkr := strings.ToUpper(strings.TrimSpace(ticker))
	excl := strings.ToUpper(strings.TrimSpace(excludeTicker))

	if tkr == "" || random {
		picked, err := r.pickTrendTicker(ctx, excl)
		if err != nil {
			return nil, err
		}
		if picked == "" {
			return nil, nil
		}
		tkr = picked
	}

	var companyName string
	_ = r.pool.QueryRow(ctx, `SELECT COALESCE(company_name, '') FROM dim_tickers WHERE ticker = $1`, tkr).Scan(&companyName)

	rows, err := r.pool.Query(ctx, `
		WITH recent_dates AS (
			SELECT DISTINCT trade_date
			FROM fact_broker_summaries
			WHERE ticker = $1
			ORDER BY trade_date DESC
			LIMIT 30
		),
		ranked AS (
			SELECT
				b.trade_date,
				b.side,
				b.broker_type,
				b.value,
				b.lot,
				b.avg_price,
				b.broker_code,
				ROW_NUMBER() OVER (PARTITION BY b.trade_date, b.side ORDER BY b.value DESC, b.lot DESC) AS rn
			FROM fact_broker_summaries b
			INNER JOIN recent_dates d ON d.trade_date = b.trade_date
			WHERE b.ticker = $1
		)
		SELECT
			trade_date,
			COALESCE(SUM(value) FILTER (WHERE side = 'BUY'), 0)::text,
			COALESCE(SUM(value) FILTER (WHERE side = 'SELL'), 0)::text,
			COALESCE(SUM(value) FILTER (WHERE side = 'BUY' AND rn <= 5), 0)::text,
			COALESCE(SUM(value) FILTER (WHERE side = 'SELL' AND rn <= 5), 0)::text,
			COALESCE(SUM(value) FILTER (WHERE side = 'BUY' AND broker_type = 'Asing'), 0)::text,
			COALESCE(SUM(value) FILTER (WHERE side = 'SELL' AND broker_type = 'Asing'), 0)::text,
			COALESCE(SUM(lot) FILTER (WHERE side = 'BUY'), 0),
			COALESCE(SUM(avg_price * lot) / NULLIF(SUM(lot), 0), 0)::text,
			COUNT(DISTINCT broker_code)
		FROM ranked
		GROUP BY trade_date
		ORDER BY trade_date DESC`, tkr)
	if err != nil {
		return nil, fmt.Errorf("query emitter trend for %s: %w", tkr, err)
	}
	defer rows.Close()

	var points []domain.EmitterTrendPoint
	for rows.Next() {
		var td time.Time
		var pt domain.EmitterTrendPoint
		var buyStr, sellStr, top5BuyStr, top5SellStr, fBuyStr, fSellStr, vwapStr string
		if err := rows.Scan(
			&td, &buyStr, &sellStr, &top5BuyStr, &top5SellStr,
			&fBuyStr, &fSellStr, &pt.BuyLot, &vwapStr, &pt.BrokerCount,
		); err != nil {
			return nil, err
		}
		pt.TradeDate = td.Format("2006-01-02")
		pt.BuyValue, _ = decimal.NewFromString(buyStr)
		pt.SellValue, _ = decimal.NewFromString(sellStr)
		pt.Top5BuyValue, _ = decimal.NewFromString(top5BuyStr)
		pt.Top5SellValue, _ = decimal.NewFromString(top5SellStr)
		pt.ForeignBuyValue, _ = decimal.NewFromString(fBuyStr)
		pt.ForeignSellValue, _ = decimal.NewFromString(fSellStr)
		pt.ForeignNet = pt.ForeignBuyValue.Sub(pt.ForeignSellValue)
		pt.AvgPrice, _ = decimal.NewFromString(vwapStr)
		points = append(points, pt)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(points) == 0 {
		return nil, nil
	}

	for i, j := 0, len(points)-1; i < j; i, j = i+1, j-1 {
		points[i], points[j] = points[j], points[i]
	}

	last := points[len(points)-1]
	trend := &domain.EmitterTrend{
		Ticker:         tkr,
		CompanyName:    companyName,
		LatestDate:     last.TradeDate,
		DaysCount:      len(points),
		Points:         points,
		TotalBuyValue:  last.BuyValue,
		ForeignNet:     last.ForeignNet,
		LatestAvgPrice: last.AvgPrice,
	}
	if len(points) >= 2 && points[0].AvgPrice.IsPositive() {
		pctDec := last.AvgPrice.Sub(points[0].AvgPrice).Div(points[0].AvgPrice).Mul(decimal.NewFromInt(100))
		trend.PriceChangePct, _ = pctDec.Float64()
	}

	buys, sells, err := r.QueryBroksum(ctx, domain.BroksumFilter{
		Ticker:    tkr,
		TradeDate: last.TradeDate,
		SortBy:    "value",
		SortDir:   "desc",
	})
	if err == nil {
		if len(buys) > 5 {
			buys = buys[:5]
		}
		if len(sells) > 5 {
			sells = sells[:5]
		}
		trend.TopBuys = buys
		trend.TopSells = sells
	}
	return trend, nil
}

func (r *BroksumRepo) pickTrendTicker(ctx context.Context, exclude string) (string, error) {
	queries := []struct {
		sql  string
		args []any
	}{
		{
			sql:  `SELECT ticker FROM fact_broker_summaries WHERE ticker <> $1 GROUP BY ticker HAVING COUNT(DISTINCT trade_date) >= 2 ORDER BY RANDOM() LIMIT 1`,
			args: []any{exclude},
		},
		{
			sql:  `SELECT ticker FROM fact_broker_summaries GROUP BY ticker HAVING COUNT(DISTINCT trade_date) >= 2 ORDER BY RANDOM() LIMIT 1`,
			args: nil,
		},
		{
			sql:  `SELECT ticker FROM fact_broker_summaries WHERE ticker <> $1 GROUP BY ticker ORDER BY RANDOM() LIMIT 1`,
			args: []any{exclude},
		},
		{
			sql:  `SELECT ticker FROM fact_broker_summaries GROUP BY ticker ORDER BY RANDOM() LIMIT 1`,
			args: nil,
		},
	}

	for i, q := range queries {
		if exclude == "" && (i == 0 || i == 2) {
			continue
		}
		var tkr string
		err := r.pool.QueryRow(ctx, q.sql, q.args...).Scan(&tkr)
		if err == nil {
			return tkr, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return "", fmt.Errorf("pick random emitter: %w", err)
		}
	}
	return "", nil
}

// ListTickersByTurnover returns tickers from fact_broker_summaries on tradeDate ordered by
// total IDR turnover descending (ignoring zero-value tickers). When limit > 0, at most
// limit tickers are returned.
func (r *BroksumRepo) ListTickersByTurnover(ctx context.Context, tradeDate string, limit int) ([]string, error) {
	dateStr := strings.TrimSpace(tradeDate)
	if dateStr == "" {
		return nil, nil
	}
	query := `
		SELECT ticker
		FROM fact_broker_summaries
		WHERE trade_date = $1::date
		GROUP BY ticker
		HAVING COALESCE(SUM(value), 0) > 0
		ORDER BY COALESCE(SUM(value), 0) DESC, ticker ASC`
	args := []any{dateStr}
	if limit > 0 {
		query += ` LIMIT $2`
		args = append(args, limit)
	}
	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list tickers by turnover: %w", err)
	}
	defer rows.Close()

	var tickers []string
	for rows.Next() {
		var tkr string
		if err := rows.Scan(&tkr); err != nil {
			return nil, fmt.Errorf("scan turnover ticker: %w", err)
		}
		tickers = append(tickers, tkr)
	}
	return tickers, rows.Err()
}
