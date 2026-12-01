package storage

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"

	"stockbit-capture/internal/domain"
)

type TradeBookResult struct {
	Job          domain.CaptureJob
	Rows         []domain.TradeBookLevel
	AttemptCount int
}

type TradeBookRepo struct {
	pool *pgxpool.Pool
}

func NewTradeBookRepo(pool *pgxpool.Pool) *TradeBookRepo {
	return &TradeBookRepo{pool: pool}
}

// SaveBatch writes aggregated fact_trade_books price levels and updates etl_capture_logs
// to DONE (data_type = 'TRADE_BOOK') in one PostgreSQL transaction.
func (r *TradeBookRepo) SaveBatch(ctx context.Context, items []TradeBookResult) error {
	if len(items) == 0 {
		return nil
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin fact_trade_books batch tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var allRows []domain.TradeBookLevel
	for _, it := range items {
		allRows = append(allRows, it.Rows...)
	}
	if err := upsertTradeBookRowsTx(ctx, tx, allRows); err != nil {
		return err
	}

	const logDoneSQL = `
		INSERT INTO etl_capture_logs (trade_date, ticker, data_type, status, attempt_count, row_count, error_message, captured_at, updated_at)
		VALUES ($1::date, $2::text, 'TRADE_BOOK', 'DONE', $3::int, $4::int, NULL, NOW(), NOW())
		ON CONFLICT (trade_date, ticker, data_type) DO UPDATE SET
			status        = 'DONE',
			attempt_count = GREATEST(etl_capture_logs.attempt_count, EXCLUDED.attempt_count),
			row_count     = EXCLUDED.row_count,
			error_message = NULL,
			captured_at   = NOW(),
			updated_at    = NOW()`

	for _, it := range items {
		tkr := strings.ToUpper(strings.TrimSpace(it.Job.Ticker))
		if tkr == "" {
			continue
		}
		attempts := it.AttemptCount
		if attempts < 1 {
			attempts = 1
		}
		if _, err := tx.Exec(ctx, logDoneSQL, it.Job.TradeDate.Format("2006-01-02"), tkr, attempts, len(it.Rows)); err != nil {
			return fmt.Errorf("update etl_capture_logs for trade_book %s: %w", tkr, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit fact_trade_books batch tx: %w", err)
	}
	return nil
}

func upsertTradeBookRowsTx(ctx context.Context, tx pgx.Tx, rawRows []domain.TradeBookLevel) error {
	dedupIdx := make(map[string]int, len(rawRows))
	rows := make([]domain.TradeBookLevel, 0, len(rawRows))
	for _, row := range rawRows {
		tkr := strings.ToUpper(strings.TrimSpace(row.Ticker))
		if tkr == "" || !row.Price.IsPositive() {
			continue
		}
		row.Ticker = tkr
		key := row.TradeDate.Format("2006-01-02") + "|" + tkr + "|" + row.Price.StringFixed(2)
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
		INSERT INTO fact_trade_books (
			trade_date, ticker, price, prev_close,
			buy_lot, buy_freq, buy_value,
			sell_lot, sell_freq, sell_value,
			pre_open_lot, pre_open_freq, pre_open_value,
			post_close_lot, post_close_freq, post_close_value,
			total_lot, total_freq, total_value
		)
		SELECT
			td, tk, pr, pc,
			bl, bf, bv,
			sl, sf, sv,
			pol, pof, pov,
			pcl, pcf, pcv,
			tl, tf, tv
		FROM UNNEST(
			$1::date[], $2::text[], $3::numeric[], $4::numeric[],
			$5::numeric[], $6::int[], $7::numeric[],
			$8::numeric[], $9::int[], $10::numeric[],
			$11::numeric[], $12::int[], $13::numeric[],
			$14::numeric[], $15::int[], $16::numeric[],
			$17::numeric[], $18::int[], $19::numeric[]
		) AS t(td, tk, pr, pc, bl, bf, bv, sl, sf, sv, pol, pof, pov, pcl, pcf, pcv, tl, tf, tv)
		ON CONFLICT (trade_date, ticker, price) DO UPDATE SET
			prev_close       = EXCLUDED.prev_close,
			buy_lot          = EXCLUDED.buy_lot,
			buy_freq         = EXCLUDED.buy_freq,
			buy_value        = EXCLUDED.buy_value,
			sell_lot         = EXCLUDED.sell_lot,
			sell_freq        = EXCLUDED.sell_freq,
			sell_value       = EXCLUDED.sell_value,
			pre_open_lot     = EXCLUDED.pre_open_lot,
			pre_open_freq    = EXCLUDED.pre_open_freq,
			pre_open_value   = EXCLUDED.pre_open_value,
			post_close_lot   = EXCLUDED.post_close_lot,
			post_close_freq  = EXCLUDED.post_close_freq,
			post_close_value = EXCLUDED.post_close_value,
			total_lot        = EXCLUDED.total_lot,
			total_freq       = EXCLUDED.total_freq,
			total_value      = EXCLUDED.total_value`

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
		prices := make([]string, n)
		prevCloses := make([]string, n)
		buyLots := make([]string, n)
		buyFreqs := make([]int32, n)
		buyVals := make([]string, n)
		sellLots := make([]string, n)
		sellFreqs := make([]int32, n)
		sellVals := make([]string, n)
		preLots := make([]string, n)
		preFreqs := make([]int32, n)
		preVals := make([]string, n)
		postLots := make([]string, n)
		postFreqs := make([]int32, n)
		postVals := make([]string, n)
		totLots := make([]string, n)
		totFreqs := make([]int32, n)
		totVals := make([]string, n)

		for i, row := range chunk {
			dates[i] = row.TradeDate.Format("2006-01-02")
			tickers[i] = row.Ticker
			prices[i] = row.Price.StringFixed(2)
			prevCloses[i] = row.PrevClose.StringFixed(2)
			buyLots[i] = row.BuyLot.StringFixed(2)
			buyFreqs[i] = int32(row.BuyFreq)
			buyVals[i] = row.BuyValue.StringFixed(2)
			sellLots[i] = row.SellLot.StringFixed(2)
			sellFreqs[i] = int32(row.SellFreq)
			sellVals[i] = row.SellValue.StringFixed(2)
			preLots[i] = row.PreOpenLot.StringFixed(2)
			preFreqs[i] = int32(row.PreOpenFreq)
			preVals[i] = row.PreOpenValue.StringFixed(2)
			postLots[i] = row.PostCloseLot.StringFixed(2)
			postFreqs[i] = int32(row.PostCloseFreq)
			postVals[i] = row.PostCloseValue.StringFixed(2)
			totLots[i] = row.TotalLot.StringFixed(2)
			totFreqs[i] = int32(row.TotalFreq)
			totVals[i] = row.TotalValue.StringFixed(2)
		}

		if _, err := tx.Exec(ctx, upsertSQL,
			dates, tickers, prices, prevCloses,
			buyLots, buyFreqs, buyVals,
			sellLots, sellFreqs, sellVals,
			preLots, preFreqs, preVals,
			postLots, postFreqs, postVals,
			totLots, totFreqs, totVals,
		); err != nil {
			return fmt.Errorf("upsert fact_trade_books chunk [%d:%d]: %w", start, end, err)
		}
	}
	return nil
}

func (r *TradeBookRepo) GetSummary(ctx context.Context, ticker, tradeDate string) (domain.TradeBookSummary, error) {
	var sum domain.TradeBookSummary
	tkr := strings.ToUpper(strings.TrimSpace(ticker))
	td := strings.TrimSpace(tradeDate)
	if tkr == "" || td == "" {
		return sum, nil
	}

	rows, err := r.pool.Query(ctx, `
		SELECT
			trade_date, ticker, price::text, prev_close::text,
			buy_lot::text, buy_freq, buy_value::text,
			sell_lot::text, sell_freq, sell_value::text,
			pre_open_lot::text, pre_open_freq, pre_open_value::text,
			post_close_lot::text, post_close_freq, post_close_value::text,
			total_lot::text, total_freq, total_value::text, created_at
		FROM fact_trade_books
		WHERE ticker = $1 AND trade_date = $2::date
		ORDER BY price DESC`, tkr, td)
	if err != nil {
		return sum, fmt.Errorf("query fact_trade_books: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var lv domain.TradeBookLevel
		var pStr, pcStr, blStr, bvStr, slStr, svStr, polStr, povStr, pclStr, pcvStr, tlStr, tvStr string
		if err := rows.Scan(
			&lv.TradeDate, &lv.Ticker, &pStr, &pcStr,
			&blStr, &lv.BuyFreq, &bvStr,
			&slStr, &lv.SellFreq, &svStr,
			&polStr, &lv.PreOpenFreq, &povStr,
			&pclStr, &lv.PostCloseFreq, &pcvStr,
			&tlStr, &lv.TotalFreq, &tvStr, &lv.CreatedAt,
		); err != nil {
			return sum, err
		}
		lv.Price, _ = decimal.NewFromString(pStr)
		lv.PrevClose, _ = decimal.NewFromString(pcStr)
		lv.BuyLot, _ = decimal.NewFromString(blStr)
		lv.BuyValue, _ = decimal.NewFromString(bvStr)
		lv.SellLot, _ = decimal.NewFromString(slStr)
		lv.SellValue, _ = decimal.NewFromString(svStr)
		lv.PreOpenLot, _ = decimal.NewFromString(polStr)
		lv.PreOpenValue, _ = decimal.NewFromString(povStr)
		lv.PostCloseLot, _ = decimal.NewFromString(pclStr)
		lv.PostCloseValue, _ = decimal.NewFromString(pcvStr)
		lv.TotalLot, _ = decimal.NewFromString(tlStr)
		lv.TotalValue, _ = decimal.NewFromString(tvStr)

		sum.Levels = append(sum.Levels, lv)
		if sum.PrevClose.IsZero() && lv.PrevClose.IsPositive() {
			sum.PrevClose = lv.PrevClose
		}
		if sum.HighPrice.IsZero() || lv.Price.GreaterThan(sum.HighPrice) {
			sum.HighPrice = lv.Price
		}
		if sum.LowPrice.IsZero() || lv.Price.LessThan(sum.LowPrice) {
			sum.LowPrice = lv.Price
		}
		if lv.TotalLot.GreaterThan(sum.MaxLevelLot) {
			sum.MaxLevelLot = lv.TotalLot
		}

		sum.TotalLot = sum.TotalLot.Add(lv.TotalLot)
		sum.TotalValue = sum.TotalValue.Add(lv.TotalValue)
		sum.TotalFreq += int64(lv.TotalFreq)
		sum.BuyLot = sum.BuyLot.Add(lv.BuyLot)
		sum.BuyValue = sum.BuyValue.Add(lv.BuyValue)
		sum.BuyFreq += int64(lv.BuyFreq)
		sum.SellLot = sum.SellLot.Add(lv.SellLot)
		sum.SellValue = sum.SellValue.Add(lv.SellValue)
		sum.SellFreq += int64(lv.SellFreq)
		sum.PreOpenLot = sum.PreOpenLot.Add(lv.PreOpenLot)
		sum.PreOpenValue = sum.PreOpenValue.Add(lv.PreOpenValue)
		sum.PreOpenFreq += int64(lv.PreOpenFreq)
		sum.PostCloseLot = sum.PostCloseLot.Add(lv.PostCloseLot)
		sum.PostCloseValue = sum.PostCloseValue.Add(lv.PostCloseValue)
		sum.PostCloseFreq += int64(lv.PostCloseFreq)
	}
	if err := rows.Err(); err != nil {
		return sum, err
	}
	if sum.TotalLot.IsPositive() {
		sum.VWAP = sum.TotalValue.Div(sum.TotalLot.Mul(decimal.NewFromInt(100))).Round(2)
	}
	return sum, nil
}

func (r *TradeBookRepo) GetAvailableDates(ctx context.Context, ticker string, limit int) ([]string, error) {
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
			FROM fact_trade_books
			WHERE ticker = $1
			ORDER BY trade_date DESC
			LIMIT $2`, tkr, limit)
	} else {
		rows, err = r.pool.Query(ctx, `
			SELECT DISTINCT trade_date
			FROM fact_trade_books
			ORDER BY trade_date DESC
			LIMIT $1`, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("query available fact_trade_books dates: %w", err)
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

func (r *TradeBookRepo) CountByTickerAndDate(ctx context.Context, ticker, tradeDate string) (int64, error) {
	tkr := strings.ToUpper(strings.TrimSpace(ticker))
	if tkr == "" || strings.TrimSpace(tradeDate) == "" {
		return 0, nil
	}
	var cnt int64
	err := r.pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM fact_trade_books
		WHERE ticker = $1 AND trade_date = $2::date`, tkr, tradeDate).Scan(&cnt)
	return cnt, err
}

// HasCaptureOrRows reports whether Trade Book levels exist for the ticker and date
// or etl_capture_logs already recorded TRADE_BOOK as DONE (e.g. zero-volume day).
func (r *TradeBookRepo) HasCaptureOrRows(ctx context.Context, ticker, tradeDate string) (bool, error) {
	tkr := strings.ToUpper(strings.TrimSpace(ticker))
	dateStr := strings.TrimSpace(tradeDate)
	if tkr == "" || dateStr == "" {
		return false, nil
	}
	var exists bool
	err := r.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM fact_trade_books
			WHERE ticker = $1 AND trade_date = $2::date
		) OR EXISTS (
			SELECT 1
			FROM etl_capture_logs
			WHERE trade_date = $2::date
			  AND ticker = $1
			  AND data_type = 'TRADE_BOOK'
			  AND status = 'DONE'
		)`, tkr, dateStr).Scan(&exists)
	return exists, err
}
