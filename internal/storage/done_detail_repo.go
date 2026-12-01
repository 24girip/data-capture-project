package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"

	"stockbit-capture/internal/domain"
)

type DoneDetailResult struct {
	TradeDate    time.Time
	Ticker       string
	Rows         []domain.DoneDetail
	AttemptCount int
}

type DoneDetailRepo struct {
	pool *pgxpool.Pool
}

func NewDoneDetailRepo(pool *pgxpool.Pool) *DoneDetailRepo {
	return &DoneDetailRepo{pool: pool}
}

// UpsertTrades persists a slice of running-trade rows in one transaction without
// updating etl_capture_logs (used for mid-ticker incremental flushes during full-day pagination).
func (r *DoneDetailRepo) UpsertTrades(ctx context.Context, rawRows []domain.DoneDetail) error {
	if len(rawRows) == 0 {
		return nil
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin fact_done_details upsert tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := upsertDoneDetailRowsTx(ctx, tx, rawRows); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit fact_done_details upsert tx: %w", err)
	}
	return nil
}

// SaveBatch deduplicates running-trade ticks in memory, upserts into fact_done_details,
// and updates etl_capture_logs with data_type = 'DONE_DETAIL' in one transaction.
func (r *DoneDetailRepo) SaveBatch(ctx context.Context, items []DoneDetailResult) error {
	if len(items) == 0 {
		return nil
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin fact_done_details batch tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var allRows []domain.DoneDetail
	for _, item := range items {
		allRows = append(allRows, item.Rows...)
	}
	if err := upsertDoneDetailRowsTx(ctx, tx, allRows); err != nil {
		return err
	}

	const logDoneSQL = `
		INSERT INTO etl_capture_logs (trade_date, ticker, data_type, status, attempt_count, row_count, error_message, captured_at, updated_at)
		VALUES (
			$1::date,
			$2::text,
			'DONE_DETAIL',
			'DONE',
			$3::int,
			COALESCE((SELECT COUNT(*)::int FROM fact_done_details WHERE trade_date = $1::date AND ticker = $2::text), $4::int),
			NULL,
			NOW(),
			NOW()
		)
		ON CONFLICT (trade_date, ticker, data_type) DO UPDATE SET
			status        = 'DONE',
			attempt_count = GREATEST(etl_capture_logs.attempt_count, EXCLUDED.attempt_count),
			row_count     = EXCLUDED.row_count,
			error_message = NULL,
			captured_at   = NOW(),
			updated_at    = NOW()`

	for _, item := range items {
		tkr := strings.ToUpper(strings.TrimSpace(item.Ticker))
		if tkr == "" {
			continue
		}
		attempts := item.AttemptCount
		if attempts < 1 {
			attempts = 1
		}
		if _, err := tx.Exec(ctx, logDoneSQL, item.TradeDate.Format("2006-01-02"), tkr, attempts, len(item.Rows)); err != nil {
			return fmt.Errorf("update etl_capture_logs for done_detail %s: %w", tkr, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit fact_done_details batch tx: %w", err)
	}
	return nil
}

func upsertDoneDetailRowsTx(ctx context.Context, tx pgx.Tx, rawRows []domain.DoneDetail) error {
	// Deduplicate by PK (trade_date, ticker, trade_number) so UNNEST ON CONFLICT never hits the same row twice.
	dedupIdx := make(map[string]int, len(rawRows))
	rows := make([]domain.DoneDetail, 0, len(rawRows))
	for _, row := range rawRows {
		tkr := strings.ToUpper(strings.TrimSpace(row.Ticker))
		tn := strings.TrimSpace(row.TradeNumber)
		if tkr == "" || tn == "" {
			continue
		}
		row.Ticker = tkr
		row.TradeNumber = tn
		if row.TradeTime == "" {
			row.TradeTime = "00:00:00"
		}
		if row.Action == "" {
			row.Action = domain.ActionOther
		}
		if row.MarketBoard == "" {
			row.MarketBoard = "RG"
		}
		key := row.TradeDate.Format("2006-01-02") + "|" + tkr + "|" + tn
		if idx, exists := dedupIdx[key]; exists {
			rows[idx] = row
		} else {
			dedupIdx[key] = len(rows)
			rows = append(rows, row)
		}
	}
	if len(rows) == 0 {
		return nil
	}

	const upsertSQL = `
		INSERT INTO fact_done_details (
			trade_date, ticker, trade_number, trade_time,
			price, lot, value, change_text, action, market_board,
			buyer_broker, buyer_type, seller_broker, seller_type
		)
		SELECT
			td, tk, tn, tt,
			pr, lt, vl, chg, act, mb,
			bb, bt, sb, st
		FROM UNNEST(
			$1::date[], $2::text[], $3::text[], $4::time[],
			$5::numeric[], $6::numeric[], $7::numeric[], $8::text[], $9::text[], $10::text[],
			$11::text[], $12::text[], $13::text[], $14::text[]
		) AS t(td, tk, tn, tt, pr, lt, vl, chg, act, mb, bb, bt, sb, st)
		ON CONFLICT (trade_date, ticker, trade_number) DO UPDATE SET
			trade_time    = EXCLUDED.trade_time,
			price         = EXCLUDED.price,
			lot           = EXCLUDED.lot,
			value         = EXCLUDED.value,
			change_text   = COALESCE(NULLIF(EXCLUDED.change_text, ''), fact_done_details.change_text),
			action        = CASE WHEN EXCLUDED.action <> 'OTHER' THEN EXCLUDED.action ELSE fact_done_details.action END,
			market_board  = EXCLUDED.market_board,
			buyer_broker  = COALESCE(NULLIF(EXCLUDED.buyer_broker, ''), fact_done_details.buyer_broker),
			buyer_type    = COALESCE(NULLIF(EXCLUDED.buyer_type, ''), fact_done_details.buyer_type),
			seller_broker = COALESCE(NULLIF(EXCLUDED.seller_broker, ''), fact_done_details.seller_broker),
			seller_type   = COALESCE(NULLIF(EXCLUDED.seller_type, ''), fact_done_details.seller_type)`

	const chunkSize = 2000
	for start := 0; start < len(rows); start += chunkSize {
		end := start + chunkSize
		if end > len(rows) {
			end = len(rows)
		}
		chunk := rows[start:end]
		n := len(chunk)

		dates := make([]string, n)
		tickers := make([]string, n)
		tradeNumbers := make([]string, n)
		tradeTimes := make([]string, n)
		prices := make([]string, n)
		lots := make([]string, n)
		values := make([]string, n)
		changes := make([]string, n)
		actions := make([]string, n)
		boards := make([]string, n)
		buyerBrokers := make([]string, n)
		buyerTypes := make([]string, n)
		sellerBrokers := make([]string, n)
		sellerTypes := make([]string, n)

		for i, row := range chunk {
			dates[i] = row.TradeDate.Format("2006-01-02")
			tickers[i] = row.Ticker
			tradeNumbers[i] = row.TradeNumber
			tradeTimes[i] = row.TradeTime
			prices[i] = row.Price.StringFixed(2)
			lots[i] = row.Lot.StringFixed(2)
			values[i] = row.Value.StringFixed(2)
			changes[i] = row.ChangeText
			actions[i] = row.Action
			boards[i] = row.MarketBoard
			buyerBrokers[i] = row.BuyerBroker
			buyerTypes[i] = row.BuyerType
			sellerBrokers[i] = row.SellerBroker
			sellerTypes[i] = row.SellerType
		}

		if _, err := tx.Exec(ctx, upsertSQL,
			dates, tickers, tradeNumbers, tradeTimes,
			prices, lots, values, changes, actions, boards,
			buyerBrokers, buyerTypes, sellerBrokers, sellerTypes,
		); err != nil {
			return fmt.Errorf("upsert fact_done_details chunk [%d:%d]: %w", start, end, err)
		}
	}
	return nil
}

func buildDoneDetailWhere(f domain.DoneDetailFilter) (string, []any) {
	var conds []string
	var args []any
	addCond := func(expr string, val any) {
		args = append(args, val)
		conds = append(conds, fmt.Sprintf(expr, len(args)))
	}

	if tkr := strings.ToUpper(strings.TrimSpace(f.Ticker)); tkr != "" {
		addCond("ticker = $%d", tkr)
	}
	if td := strings.TrimSpace(f.TradeDate); td != "" {
		addCond("trade_date = $%d::date", td)
	}
	if brk := strings.ToUpper(strings.TrimSpace(f.BrokerCode)); brk != "" {
		switch strings.ToUpper(strings.TrimSpace(f.BrokerSide)) {
		case domain.SideBuy:
			addCond("buyer_broker = $%d", brk)
		case domain.SideSell:
			addCond("seller_broker = $%d", brk)
		default:
			args = append(args, brk)
			p := len(args)
			conds = append(conds, fmt.Sprintf("(buyer_broker = $%d OR seller_broker = $%d)", p, p))
		}
	}
	if act := strings.ToUpper(strings.TrimSpace(f.Action)); act != "" && act != "ALL" {
		addCond("action = $%d", act)
	}
	if mb := strings.ToUpper(strings.TrimSpace(f.MarketBoard)); mb != "" && mb != "ALL" {
		addCond("market_board = $%d", mb)
	}
	if f.MinLot > 0 {
		addCond("lot >= $%d", f.MinLot)
	}

	if len(conds) == 0 {
		return "", nil
	}
	return "WHERE " + strings.Join(conds, " AND "), args
}

func (r *DoneDetailRepo) QueryDoneDetails(ctx context.Context, f domain.DoneDetailFilter) ([]domain.DoneDetail, int64, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = 50
	}
	offset := f.Offset
	if offset < 0 {
		offset = 0
	}

	where, args := buildDoneDetailWhere(f)

	var total int64
	if err := r.pool.QueryRow(ctx, "SELECT COUNT(*) FROM fact_done_details "+where, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count fact_done_details: %w", err)
	}

	sortCol := "trade_time"
	switch strings.ToLower(strings.TrimSpace(f.SortBy)) {
	case "price":
		sortCol = "price"
	case "lot":
		sortCol = "lot"
	case "value":
		sortCol = "value"
	}
	sortDir := "DESC"
	if strings.EqualFold(strings.TrimSpace(f.SortDir), "asc") {
		sortDir = "ASC"
	}
	orderBy := fmt.Sprintf("ORDER BY %s %s, trade_time DESC, trade_number DESC", sortCol, sortDir)

	limitPH := fmt.Sprintf("$%d", len(args)+1)
	offsetPH := fmt.Sprintf("$%d", len(args)+2)
	listArgs := append(append([]any(nil), args...), limit, offset)

	query := fmt.Sprintf(`
		SELECT
			trade_date, ticker, trade_number, TO_CHAR(trade_time, 'HH24:MI:SS'),
			price::text, lot::text, value::text, change_text, action, market_board,
			buyer_broker, buyer_type, seller_broker, seller_type, created_at
		FROM fact_done_details
		%s
		%s
		LIMIT %s OFFSET %s`, where, orderBy, limitPH, offsetPH)

	rows, err := r.pool.Query(ctx, query, listArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("query fact_done_details: %w", err)
	}
	defer rows.Close()

	var out []domain.DoneDetail
	for rows.Next() {
		var d domain.DoneDetail
		var priceStr, lotStr, valStr string
		if err := rows.Scan(
			&d.TradeDate, &d.Ticker, &d.TradeNumber, &d.TradeTime,
			&priceStr, &lotStr, &valStr, &d.ChangeText, &d.Action, &d.MarketBoard,
			&d.BuyerBroker, &d.BuyerType, &d.SellerBroker, &d.SellerType, &d.CreatedAt,
		); err != nil {
			return nil, 0, err
		}
		d.Price, _ = decimal.NewFromString(priceStr)
		d.Lot, _ = decimal.NewFromString(lotStr)
		d.Value, _ = decimal.NewFromString(valStr)
		out = append(out, d)
	}
	return out, total, rows.Err()
}

func (r *DoneDetailRepo) GetSummary(ctx context.Context, f domain.DoneDetailFilter) (domain.DoneDetailSummary, error) {
	var sum domain.DoneDetailSummary
	where, args := buildDoneDetailWhere(f)

	var totalLotStr, totalValStr, hakaLotStr, hakaValStr, hakiLotStr, hakiValStr, highStr, lowStr string
	aggSQL := fmt.Sprintf(`
		SELECT
			COUNT(*),
			COALESCE(SUM(lot), 0)::text,
			COALESCE(SUM(value), 0)::text,
			COALESCE(SUM(lot) FILTER (WHERE action = 'BUY'), 0)::text,
			COALESCE(SUM(value) FILTER (WHERE action = 'BUY'), 0)::text,
			COUNT(*) FILTER (WHERE action = 'BUY'),
			COALESCE(SUM(lot) FILTER (WHERE action = 'SELL'), 0)::text,
			COALESCE(SUM(value) FILTER (WHERE action = 'SELL'), 0)::text,
			COUNT(*) FILTER (WHERE action = 'SELL'),
			COALESCE(MAX(price), 0)::text,
			COALESCE(MIN(price), 0)::text
		FROM fact_done_details
		%s`, where)

	if err := r.pool.QueryRow(ctx, aggSQL, args...).Scan(
		&sum.TotalTrades, &totalLotStr, &totalValStr,
		&hakaLotStr, &hakaValStr, &sum.HakaTrades,
		&hakiLotStr, &hakiValStr, &sum.HakiTrades,
		&highStr, &lowStr,
	); err != nil {
		return sum, fmt.Errorf("aggregate fact_done_details: %w", err)
	}

	sum.TotalLot, _ = decimal.NewFromString(totalLotStr)
	sum.TotalValue, _ = decimal.NewFromString(totalValStr)
	sum.HakaLot, _ = decimal.NewFromString(hakaLotStr)
	sum.HakaValue, _ = decimal.NewFromString(hakaValStr)
	sum.HakiLot, _ = decimal.NewFromString(hakiLotStr)
	sum.HakiValue, _ = decimal.NewFromString(hakiValStr)
	sum.HighPrice, _ = decimal.NewFromString(highStr)
	sum.LowPrice, _ = decimal.NewFromString(lowStr)
	if sum.TotalLot.IsPositive() {
		sum.VWAP = sum.TotalValue.Div(sum.TotalLot.Mul(decimal.NewFromInt(100))).Round(2)
	}

	lastSQL := fmt.Sprintf(`
		SELECT price::text
		FROM fact_done_details
		%s
		ORDER BY trade_date DESC, trade_time DESC, trade_number DESC
		LIMIT 1`, where)
	var lastStr string
	if err := r.pool.QueryRow(ctx, lastSQL, args...).Scan(&lastStr); err == nil {
		sum.LastPrice, _ = decimal.NewFromString(lastStr)
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return sum, fmt.Errorf("query fact_done_details last price: %w", err)
	}

	bucketSQL := fmt.Sprintf(`
		SELECT
			price::text,
			COALESCE(SUM(lot) FILTER (WHERE action = 'BUY'), 0)::text AS buy_lot,
			COALESCE(SUM(lot) FILTER (WHERE action = 'SELL'), 0)::text AS sell_lot,
			COALESCE(SUM(lot) FILTER (WHERE action NOT IN ('BUY', 'SELL')), 0)::text AS other_lot,
			COALESCE(SUM(lot), 0)::text AS total_lot,
			COALESCE(SUM(value), 0)::text AS total_val,
			COUNT(*) AS cnt
		FROM fact_done_details
		%s
		GROUP BY price
		ORDER BY price DESC
		LIMIT 25`, where)

	rows, err := r.pool.Query(ctx, bucketSQL, args...)
	if err != nil {
		return sum, fmt.Errorf("query fact_done_details price buckets: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var b domain.DoneDetailPriceBucket
		var pStr, buyStr, sellStr, otherStr, totStr, vStr string
		if err := rows.Scan(&pStr, &buyStr, &sellStr, &otherStr, &totStr, &vStr, &b.TradeCount); err != nil {
			return sum, err
		}
		b.Price, _ = decimal.NewFromString(pStr)
		b.BuyLot, _ = decimal.NewFromString(buyStr)
		b.SellLot, _ = decimal.NewFromString(sellStr)
		b.OtherLot, _ = decimal.NewFromString(otherStr)
		b.TotalLot, _ = decimal.NewFromString(totStr)
		b.TotalValue, _ = decimal.NewFromString(vStr)
		if b.TotalLot.GreaterThan(sum.MaxBucketLot) {
			sum.MaxBucketLot = b.TotalLot
		}
		sum.PriceBuckets = append(sum.PriceBuckets, b)
	}
	return sum, rows.Err()
}

func (r *DoneDetailRepo) GetAvailableDates(ctx context.Context, ticker string, limit int) ([]string, error) {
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
			FROM fact_done_details
			WHERE ticker = $1
			ORDER BY trade_date DESC
			LIMIT $2`, tkr, limit)
	} else {
		rows, err = r.pool.Query(ctx, `
			SELECT DISTINCT trade_date
			FROM fact_done_details
			ORDER BY trade_date DESC
			LIMIT $1`, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("query available fact_done_details dates: %w", err)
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

func (r *DoneDetailRepo) CountByTickerAndDate(ctx context.Context, ticker, tradeDate string) (int64, error) {
	tkr := strings.ToUpper(strings.TrimSpace(ticker))
	if tkr == "" || strings.TrimSpace(tradeDate) == "" {
		return 0, nil
	}
	var cnt int64
	err := r.pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM fact_done_details
		WHERE ticker = $1 AND trade_date = $2::date`, tkr, tradeDate).Scan(&cnt)
	return cnt, err
}

// GetTradeNumberBounds returns numeric MIN/MAX trade_number bounds and persisted row count
// for resumable backward pagination or intraday top-up.
func (r *DoneDetailRepo) GetTradeNumberBounds(ctx context.Context, ticker, tradeDate string) (domain.TradeNumberBounds, error) {
	var b domain.TradeNumberBounds
	tkr := strings.ToUpper(strings.TrimSpace(ticker))
	td := strings.TrimSpace(tradeDate)
	if tkr == "" || td == "" {
		return b, nil
	}
	err := r.pool.QueryRow(ctx, `
		SELECT
			COALESCE(MIN(trade_number::bigint) FILTER (WHERE trade_number ~ '^[0-9]+$')::text, ''),
			COALESCE(MAX(trade_number::bigint) FILTER (WHERE trade_number ~ '^[0-9]+$')::text, ''),
			COUNT(*)::bigint
		FROM fact_done_details
		WHERE ticker = $1 AND trade_date = $2::date`, tkr, td).Scan(&b.MinTradeNumber, &b.MaxTradeNumber, &b.RowCount)
	if err != nil {
		return b, fmt.Errorf("query fact_done_details bounds: %w", err)
	}
	return b, nil
}

// GetTapeCaptureState checks etl_capture_logs (data_type='DONE_DETAIL') and live fact_done_details count
// for a given ticker and trade_date in a single query.
func (r *DoneDetailRepo) GetTapeCaptureState(ctx context.Context, ticker, tradeDate string) (domain.TapeCaptureState, error) {
	var st domain.TapeCaptureState
	tkr := strings.ToUpper(strings.TrimSpace(ticker))
	td := strings.TrimSpace(tradeDate)
	if tkr == "" || td == "" {
		return st, nil
	}
	err := r.pool.QueryRow(ctx, `
		SELECT
			COALESCE(cl.status, ''),
			cl.captured_at,
			COALESCE(cl.error_message, ''),
			COALESCE(dd.cnt, 0)
		FROM (SELECT $1::date AS trade_date, $2::text AS ticker) q
		LEFT JOIN etl_capture_logs cl
			ON cl.trade_date = q.trade_date AND cl.ticker = q.ticker AND cl.data_type = 'DONE_DETAIL'
		LEFT JOIN (
			SELECT COUNT(*)::bigint AS cnt
			FROM fact_done_details
			WHERE trade_date = $1::date AND ticker = $2::text
		) dd ON TRUE`, td, tkr).Scan(&st.LogStatus, &st.CapturedAt, &st.ErrorMessage, &st.RowCount)
	if err != nil {
		return st, fmt.Errorf("query tape capture state: %w", err)
	}
	return st, nil
}
