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

type OrderBookRepo struct {
	pool *pgxpool.Pool
}

func NewOrderBookRepo(pool *pgxpool.Pool) *OrderBookRepo {
	return &OrderBookRepo{pool: pool}
}

const orderBookSnapshotSelectCols = `
	id, ticker, trade_date, captured_at,
	COALESCE(last_price, 0)::text, COALESCE(prev_close, 0)::text,
	COALESCE(open_price, 0)::text, COALESCE(high_price, 0)::text,
	COALESCE(low_price, 0)::text, COALESCE(ara_price, 0)::text,
	COALESCE(arb_price, 0)::text, COALESCE(avg_price, 0)::text,
	COALESCE(volume_lot, 0), COALESCE(value_idr, 0)::text,
	COALESCE(freq, 0), COALESCE(foreign_buy, 0)::text,
	COALESCE(foreign_sell, 0)::text,
	COALESCE(total_bid_lot, 0), COALESCE(total_ask_lot, 0),
	COALESCE(total_bid_freq, 0), COALESCE(total_ask_freq, 0),
	COALESCE(iep, 0)::text, COALESCE(iev, 0)`

func scanOrderBookSnapshot(scanner interface{ Scan(dest ...any) error }) (domain.OrderBookSnapshot, error) {
	var (
		s          domain.OrderBookSnapshot
		lastStr    string
		prevStr    string
		openStr    string
		highStr    string
		lowStr     string
		araStr     string
		arbStr     string
		avgStr     string
		valStr     string
		fbuyStr    string
		fsellStr   string
		iepStr     string
	)
	err := scanner.Scan(
		&s.ID, &s.Ticker, &s.TradeDate, &s.CapturedAt,
		&lastStr, &prevStr,
		&openStr, &highStr,
		&lowStr, &araStr,
		&arbStr, &avgStr,
		&s.VolumeLot, &valStr,
		&s.Freq, &fbuyStr,
		&fsellStr,
		&s.TotalBidLot, &s.TotalAskLot,
		&s.TotalBidFreq, &s.TotalAskFreq,
		&iepStr, &s.IEV,
	)
	if err != nil {
		return s, err
	}
	s.LastPrice, _ = decimal.NewFromString(lastStr)
	s.PrevClose, _ = decimal.NewFromString(prevStr)
	s.OpenPrice, _ = decimal.NewFromString(openStr)
	s.HighPrice, _ = decimal.NewFromString(highStr)
	s.LowPrice, _ = decimal.NewFromString(lowStr)
	s.ARAPrice, _ = decimal.NewFromString(araStr)
	s.ARBPrice, _ = decimal.NewFromString(arbStr)
	s.AvgPrice, _ = decimal.NewFromString(avgStr)
	s.ValueIDR, _ = decimal.NewFromString(valStr)
	s.ForeignBuy, _ = decimal.NewFromString(fbuyStr)
	s.ForeignSell, _ = decimal.NewFromString(fsellStr)
	s.IEP, _ = decimal.NewFromString(iepStr)
	return s, nil
}

// SaveSnapshot atomically inserts fact_orderbook_snapshots, bulk-copies fact_orderbook_levels
// via pgx.CopyFrom, and updates etl_capture_logs for ORDERBOOK.
func (r *OrderBookRepo) SaveSnapshot(ctx context.Context, snap *domain.OrderBookSnapshot, attempts int) (int64, error) {
	if snap == nil {
		return 0, fmt.Errorf("snapshot cannot be nil")
	}
	if attempts < 1 {
		attempts = 1
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin orderbook tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	lastNum, err := toPGNumeric(snap.LastPrice)
	if err != nil {
		return 0, err
	}
	prevNum, err := toPGNumeric(snap.PrevClose)
	if err != nil {
		return 0, err
	}
	openNum, err := toPGNumeric(snap.OpenPrice)
	if err != nil {
		return 0, err
	}
	highNum, err := toPGNumeric(snap.HighPrice)
	if err != nil {
		return 0, err
	}
	lowNum, err := toPGNumeric(snap.LowPrice)
	if err != nil {
		return 0, err
	}
	araNum, err := toPGNumeric(snap.ARAPrice)
	if err != nil {
		return 0, err
	}
	arbNum, err := toPGNumeric(snap.ARBPrice)
	if err != nil {
		return 0, err
	}
	avgNum, err := toPGNumeric(snap.AvgPrice)
	if err != nil {
		return 0, err
	}
	valNum, err := toPGNumeric(snap.ValueIDR)
	if err != nil {
		return 0, err
	}
	fbuyNum, err := toPGNumeric(snap.ForeignBuy)
	if err != nil {
		return 0, err
	}
	fsellNum, err := toPGNumeric(snap.ForeignSell)
	if err != nil {
		return 0, err
	}
	iepNum, err := toPGNumeric(snap.IEP)
	if err != nil {
		return 0, err
	}

	ticker := strings.ToUpper(strings.TrimSpace(snap.Ticker))
	var snapshotID int64
	err = tx.QueryRow(ctx, `
		INSERT INTO fact_orderbook_snapshots (
			ticker, trade_date, captured_at,
			last_price, prev_close, open_price, high_price, low_price,
			ara_price, arb_price, avg_price, volume_lot, value_idr,
			freq, foreign_buy, foreign_sell,
			total_bid_lot, total_ask_lot, total_bid_freq, total_ask_freq,
			iep, iev
		)
		VALUES (
			$1, $2, $3,
			$4, $5, $6, $7, $8,
			$9, $10, $11, $12, $13,
			$14, $15, $16,
			$17, $18, $19, $20,
			$21, $22
		)
		RETURNING id`,
		ticker, snap.TradeDate, snap.CapturedAt,
		lastNum, prevNum, openNum, highNum, lowNum,
		araNum, arbNum, avgNum, snap.VolumeLot, valNum,
		snap.Freq, fbuyNum, fsellNum,
		snap.TotalBidLot, snap.TotalAskLot, snap.TotalBidFreq, snap.TotalAskFreq,
		iepNum, snap.IEV,
	).Scan(&snapshotID)
	if err != nil {
		return 0, fmt.Errorf("insert orderbook_snapshot: %w", err)
	}

	if len(snap.Levels) > 0 {
		rows := make([][]any, 0, len(snap.Levels))
		for _, lv := range snap.Levels {
			priceNum, err := toPGNumeric(lv.Price)
			if err != nil {
				return 0, err
			}
			rows = append(rows, []any{
				snapshotID,
				lv.Side,
				lv.LevelRank,
				priceNum,
				lv.VolumeLot,
				lv.QueueCount,
			})
		}
		_, err = tx.CopyFrom(
			ctx,
			pgx.Identifier{"fact_orderbook_levels"},
			[]string{"snapshot_id", "side", "level_rank", "price", "volume_lot", "queue_count"},
			pgx.CopyFromRows(rows),
		)
		if err != nil {
			return 0, fmt.Errorf("copy fact_orderbook_levels: %w", err)
		}
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO etl_capture_logs (trade_date, ticker, data_type, status, attempt_count, row_count, error_message, captured_at, updated_at)
		VALUES ($1, $2, 'ORDERBOOK', 'DONE', $3, $4, NULL, $5, NOW())
		ON CONFLICT (trade_date, ticker, data_type) DO UPDATE SET
			status        = 'DONE',
			attempt_count = etl_capture_logs.attempt_count + EXCLUDED.attempt_count,
			row_count     = EXCLUDED.row_count,
			error_message = NULL,
			captured_at   = EXCLUDED.captured_at,
			updated_at    = NOW()`,
		snap.TradeDate, ticker, attempts, len(snap.Levels), snap.CapturedAt)
	if err != nil {
		return 0, fmt.Errorf("update etl_capture_logs for orderbook: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit orderbook tx: %w", err)
	}
	return snapshotID, nil
}

func (r *OrderBookRepo) ListSnapshots(ctx context.Context, ticker string, limit int) ([]domain.OrderBookSnapshot, error) {
	if limit <= 0 {
		limit = 20
	}
	tkr := strings.ToUpper(strings.TrimSpace(ticker))

	var (
		rows pgx.Rows
		err  error
	)
	if tkr != "" {
		rows, err = r.pool.Query(ctx, `
			SELECT `+orderBookSnapshotSelectCols+`
			FROM fact_orderbook_snapshots
			WHERE ticker = $1
			ORDER BY captured_at DESC
			LIMIT $2`, tkr, limit)
	} else {
		rows, err = r.pool.Query(ctx, `
			SELECT `+orderBookSnapshotSelectCols+`
			FROM fact_orderbook_snapshots
			ORDER BY captured_at DESC
			LIMIT $1`, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("list orderbook snapshots: %w", err)
	}
	defer rows.Close()

	var out []domain.OrderBookSnapshot
	for rows.Next() {
		s, err := scanOrderBookSnapshot(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (r *OrderBookRepo) ListLatestPerTicker(ctx context.Context, limit int) ([]domain.OrderBookSnapshot, error) {
	if limit <= 0 {
		limit = 5
	}
	rows, err := r.pool.Query(ctx, `
		SELECT `+orderBookSnapshotSelectCols+`
		FROM (
			SELECT DISTINCT ON (ticker) *
			FROM fact_orderbook_snapshots
			ORDER BY ticker, captured_at DESC
		) latest
		ORDER BY captured_at DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list latest orderbooks per ticker: %w", err)
	}
	defer rows.Close()

	var out []domain.OrderBookSnapshot
	for rows.Next() {
		s, err := scanOrderBookSnapshot(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (r *OrderBookRepo) GetSnapshotWithLevels(ctx context.Context, ticker string, snapshotID int64) (*domain.OrderBookSnapshot, error) {
	tkr := strings.ToUpper(strings.TrimSpace(ticker))

	var row pgx.Row
	switch {
	case snapshotID > 0:
		row = r.pool.QueryRow(ctx, `
			SELECT `+orderBookSnapshotSelectCols+`
			FROM fact_orderbook_snapshots
			WHERE id = $1`, snapshotID)
	case tkr != "":
		row = r.pool.QueryRow(ctx, `
			SELECT `+orderBookSnapshotSelectCols+`
			FROM fact_orderbook_snapshots
			WHERE ticker = $1
			ORDER BY captured_at DESC
			LIMIT 1`, tkr)
	default:
		row = r.pool.QueryRow(ctx, `
			SELECT `+orderBookSnapshotSelectCols+`
			FROM fact_orderbook_snapshots
			ORDER BY captured_at DESC
			LIMIT 1`)
	}

	s, err := scanOrderBookSnapshot(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrNotFound
		}
		return nil, fmt.Errorf("get orderbook snapshot: %w", err)
	}
	if err := r.loadSnapshotLevels(ctx, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

// GetSnapshotAtOrBefore loads the most recent snapshot for ticker captured at or before targetTime.
func (r *OrderBookRepo) GetSnapshotAtOrBefore(ctx context.Context, ticker string, targetTime time.Time) (*domain.OrderBookSnapshot, error) {
	tkr := strings.ToUpper(strings.TrimSpace(ticker))
	if tkr == "" {
		return nil, domain.ErrNotFound
	}
	row := r.pool.QueryRow(ctx, `
		SELECT `+orderBookSnapshotSelectCols+`
		FROM fact_orderbook_snapshots
		WHERE ticker = $1 AND captured_at <= $2
		ORDER BY captured_at DESC
		LIMIT 1`, tkr, targetTime.UTC())

	s, err := scanOrderBookSnapshot(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrNotFound
		}
		return nil, fmt.Errorf("get orderbook snapshot at %s: %w", targetTime.Format(time.RFC3339), err)
	}
	if err := r.loadSnapshotLevels(ctx, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

func (r *OrderBookRepo) loadSnapshotLevels(ctx context.Context, s *domain.OrderBookSnapshot) error {
	rows, err := r.pool.Query(ctx, `
		SELECT snapshot_id, side, level_rank, price::text, volume_lot, COALESCE(queue_count, 0)
		FROM fact_orderbook_levels
		WHERE snapshot_id = $1
		ORDER BY side ASC, level_rank ASC`, s.ID)
	if err != nil {
		return fmt.Errorf("query fact_orderbook_levels: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var lv domain.OrderBookLevel
		var priceStr string
		if err := rows.Scan(&lv.SnapshotID, &lv.Side, &lv.LevelRank, &priceStr, &lv.VolumeLot, &lv.QueueCount); err != nil {
			return err
		}
		lv.Price, _ = decimal.NewFromString(priceStr)
		s.Levels = append(s.Levels, lv)
	}
	return rows.Err()
}
