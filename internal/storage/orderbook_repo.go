package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"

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

// SaveSnapshot atomically inserts orderbook_snapshots, bulk-copies orderbook_levels
// via pgx.CopyFrom, and updates capture_logs for ORDERBOOK.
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

	ticker := strings.ToUpper(strings.TrimSpace(snap.Ticker))
	var snapshotID int64
	err = tx.QueryRow(ctx, `
		INSERT INTO orderbook_snapshots (ticker, trade_date, captured_at, last_price, prev_close, total_bid_lot, total_ask_lot)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING id`,
		ticker, snap.TradeDate, snap.CapturedAt, lastNum, prevNum, snap.TotalBidLot, snap.TotalAskLot).
		Scan(&snapshotID)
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
			pgx.Identifier{"orderbook_levels"},
			[]string{"snapshot_id", "side", "level_rank", "price", "volume_lot", "queue_count"},
			pgx.CopyFromRows(rows),
		)
		if err != nil {
			return 0, fmt.Errorf("copy orderbook_levels: %w", err)
		}
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO capture_logs (trade_date, ticker, data_type, status, attempt_count, row_count, error_message, captured_at, updated_at)
		VALUES ($1, $2, 'ORDERBOOK', 'DONE', $3, $4, NULL, $5, NOW())
		ON CONFLICT (trade_date, ticker, data_type) DO UPDATE SET
			status        = 'DONE',
			attempt_count = capture_logs.attempt_count + EXCLUDED.attempt_count,
			row_count     = EXCLUDED.row_count,
			error_message = NULL,
			captured_at   = EXCLUDED.captured_at,
			updated_at    = NOW()`,
		snap.TradeDate, ticker, attempts, len(snap.Levels), snap.CapturedAt)
	if err != nil {
		return 0, fmt.Errorf("update capture_logs for orderbook: %w", err)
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
			SELECT id, ticker, trade_date, captured_at,
			       COALESCE(last_price, 0)::text, COALESCE(prev_close, 0)::text,
			       COALESCE(total_bid_lot, 0), COALESCE(total_ask_lot, 0)
			FROM orderbook_snapshots
			WHERE ticker = $1
			ORDER BY captured_at DESC
			LIMIT $2`, tkr, limit)
	} else {
		rows, err = r.pool.Query(ctx, `
			SELECT id, ticker, trade_date, captured_at,
			       COALESCE(last_price, 0)::text, COALESCE(prev_close, 0)::text,
			       COALESCE(total_bid_lot, 0), COALESCE(total_ask_lot, 0)
			FROM orderbook_snapshots
			ORDER BY captured_at DESC
			LIMIT $1`, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("list orderbook snapshots: %w", err)
	}
	defer rows.Close()

	var out []domain.OrderBookSnapshot
	for rows.Next() {
		var s domain.OrderBookSnapshot
		var lastStr, prevStr string
		if err := rows.Scan(&s.ID, &s.Ticker, &s.TradeDate, &s.CapturedAt, &lastStr, &prevStr, &s.TotalBidLot, &s.TotalAskLot); err != nil {
			return nil, err
		}
		s.LastPrice, _ = decimal.NewFromString(lastStr)
		s.PrevClose, _ = decimal.NewFromString(prevStr)
		out = append(out, s)
	}
	return out, rows.Err()
}

func (r *OrderBookRepo) ListLatestPerTicker(ctx context.Context, limit int) ([]domain.OrderBookSnapshot, error) {
	if limit <= 0 {
		limit = 5
	}
	rows, err := r.pool.Query(ctx, `
		SELECT id, ticker, trade_date, captured_at, last_price_text, prev_close_text, total_bid_lot, total_ask_lot
		FROM (
			SELECT DISTINCT ON (ticker)
				id, ticker, trade_date, captured_at,
				COALESCE(last_price, 0)::text AS last_price_text,
				COALESCE(prev_close, 0)::text AS prev_close_text,
				COALESCE(total_bid_lot, 0) AS total_bid_lot,
				COALESCE(total_ask_lot, 0) AS total_ask_lot
			FROM orderbook_snapshots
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
		var s domain.OrderBookSnapshot
		var lastStr, prevStr string
		if err := rows.Scan(&s.ID, &s.Ticker, &s.TradeDate, &s.CapturedAt, &lastStr, &prevStr, &s.TotalBidLot, &s.TotalAskLot); err != nil {
			return nil, err
		}
		s.LastPrice, _ = decimal.NewFromString(lastStr)
		s.PrevClose, _ = decimal.NewFromString(prevStr)
		out = append(out, s)
	}
	return out, rows.Err()
}

func (r *OrderBookRepo) GetSnapshotWithLevels(ctx context.Context, ticker string, snapshotID int64) (*domain.OrderBookSnapshot, error) {
	tkr := strings.ToUpper(strings.TrimSpace(ticker))

	var (
		s       domain.OrderBookSnapshot
		lastStr string
		prevStr string
		err     error
	)

	switch {
	case snapshotID > 0:
		err = r.pool.QueryRow(ctx, `
			SELECT id, ticker, trade_date, captured_at,
			       COALESCE(last_price, 0)::text, COALESCE(prev_close, 0)::text,
			       COALESCE(total_bid_lot, 0), COALESCE(total_ask_lot, 0)
			FROM orderbook_snapshots
			WHERE id = $1`, snapshotID).
			Scan(&s.ID, &s.Ticker, &s.TradeDate, &s.CapturedAt, &lastStr, &prevStr, &s.TotalBidLot, &s.TotalAskLot)
	case tkr != "":
		err = r.pool.QueryRow(ctx, `
			SELECT id, ticker, trade_date, captured_at,
			       COALESCE(last_price, 0)::text, COALESCE(prev_close, 0)::text,
			       COALESCE(total_bid_lot, 0), COALESCE(total_ask_lot, 0)
			FROM orderbook_snapshots
			WHERE ticker = $1
			ORDER BY captured_at DESC
			LIMIT 1`, tkr).
			Scan(&s.ID, &s.Ticker, &s.TradeDate, &s.CapturedAt, &lastStr, &prevStr, &s.TotalBidLot, &s.TotalAskLot)
	default:
		err = r.pool.QueryRow(ctx, `
			SELECT id, ticker, trade_date, captured_at,
			       COALESCE(last_price, 0)::text, COALESCE(prev_close, 0)::text,
			       COALESCE(total_bid_lot, 0), COALESCE(total_ask_lot, 0)
			FROM orderbook_snapshots
			ORDER BY captured_at DESC
			LIMIT 1`).
			Scan(&s.ID, &s.Ticker, &s.TradeDate, &s.CapturedAt, &lastStr, &prevStr, &s.TotalBidLot, &s.TotalAskLot)
	}

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrNotFound
		}
		return nil, fmt.Errorf("get orderbook snapshot: %w", err)
	}
	s.LastPrice, _ = decimal.NewFromString(lastStr)
	s.PrevClose, _ = decimal.NewFromString(prevStr)

	rows, err := r.pool.Query(ctx, `
		SELECT snapshot_id, side, level_rank, price::text, volume_lot, COALESCE(queue_count, 0)
		FROM orderbook_levels
		WHERE snapshot_id = $1
		ORDER BY side ASC, level_rank ASC`, s.ID)
	if err != nil {
		return nil, fmt.Errorf("query orderbook_levels: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var lv domain.OrderBookLevel
		var priceStr string
		if err := rows.Scan(&lv.SnapshotID, &lv.Side, &lv.LevelRank, &priceStr, &lv.VolumeLot, &lv.QueueCount); err != nil {
			return nil, err
		}
		lv.Price, _ = decimal.NewFromString(priceStr)
		s.Levels = append(s.Levels, lv)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return &s, nil
}
