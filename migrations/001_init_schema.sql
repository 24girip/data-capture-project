-- In-place idempotent rename from legacy operational names to DWH standards
DO $$
BEGIN
    IF to_regclass('public.master_tickers') IS NOT NULL AND to_regclass('public.dim_tickers') IS NULL THEN
        ALTER TABLE master_tickers RENAME TO dim_tickers;
    END IF;
    IF to_regclass('public.auth_sessions') IS NOT NULL AND to_regclass('public.etl_auth_sessions') IS NULL THEN
        ALTER TABLE auth_sessions RENAME TO etl_auth_sessions;
    END IF;
    IF to_regclass('public.capture_logs') IS NOT NULL AND to_regclass('public.etl_capture_logs') IS NULL THEN
        ALTER TABLE capture_logs RENAME TO etl_capture_logs;
    END IF;
    IF to_regclass('public.broker_summaries') IS NOT NULL AND to_regclass('public.fact_broker_summaries') IS NULL THEN
        ALTER TABLE broker_summaries RENAME TO fact_broker_summaries;
    END IF;
    IF to_regclass('public.orderbook_snapshots') IS NOT NULL AND to_regclass('public.fact_orderbook_snapshots') IS NULL THEN
        ALTER TABLE orderbook_snapshots RENAME TO fact_orderbook_snapshots;
    END IF;
    IF to_regclass('public.orderbook_levels') IS NOT NULL AND to_regclass('public.fact_orderbook_levels') IS NULL THEN
        ALTER TABLE orderbook_levels RENAME TO fact_orderbook_levels;
    END IF;
    IF to_regclass('public.done_details') IS NOT NULL AND to_regclass('public.fact_done_details') IS NULL THEN
        ALTER TABLE done_details RENAME TO fact_done_details;
    END IF;
    IF to_regclass('public.trade_books') IS NOT NULL AND to_regclass('public.fact_trade_books') IS NULL THEN
        ALTER TABLE trade_books RENAME TO fact_trade_books;
    END IF;
END $$;

-- 1. Dimension: IDX Tickers (~950+ IDX equities)
CREATE TABLE IF NOT EXISTS dim_tickers (
    ticker       VARCHAR(10) PRIMARY KEY,
    company_name TEXT,
    is_active    BOOLEAN NOT NULL DEFAULT TRUE,
    listed_date  DATE,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. ETL Auth Sessions (Stores Stockbit tokens outside .env)
CREATE TABLE IF NOT EXISTS etl_auth_sessions (
    provider      VARCHAR(32) PRIMARY KEY DEFAULT 'stockbit',
    access_token  TEXT NOT NULL,
    refresh_token TEXT,
    expires_at    TIMESTAMPTZ,
    status        VARCHAR(16) NOT NULL DEFAULT 'ACTIVE', -- ACTIVE | EXPIRED
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 3. ETL Capture Logs / Permanent Checkpoint Ledger
CREATE TABLE IF NOT EXISTS etl_capture_logs (
    trade_date    DATE NOT NULL,
    ticker        VARCHAR(10) NOT NULL REFERENCES dim_tickers(ticker),
    data_type     VARCHAR(20) NOT NULL DEFAULT 'BROKSUM', -- BROKSUM | ORDERBOOK | TRADE_BOOK | DONE_DETAIL
    status        VARCHAR(16) NOT NULL,                   -- PENDING | DONE | FAILED
    attempt_count INT NOT NULL DEFAULT 0,
    row_count     INT NOT NULL DEFAULT 0,
    error_message TEXT,
    captured_at   TIMESTAMPTZ,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (trade_date, ticker, data_type)
);

CREATE INDEX IF NOT EXISTS idx_capture_logs_status_date
    ON etl_capture_logs (data_type, status, trade_date DESC);

-- 4. Fact: Broker Summaries (Core Analytical Fact Table)
CREATE TABLE IF NOT EXISTS fact_broker_summaries (
    trade_date       DATE NOT NULL,
    ticker           VARCHAR(10) NOT NULL REFERENCES dim_tickers(ticker),
    broker_code      VARCHAR(10) NOT NULL,
    side             VARCHAR(4) NOT NULL CHECK (side IN ('BUY', 'SELL')),
    broker_type      VARCHAR(20),                         -- Asing | Lokal | Pemerintah
    lot              BIGINT NOT NULL,                     -- Always >= 0 (abs of blot/slot)
    gross_shares     BIGINT,                              -- From blotv/slotv (lembar)
    value            NUMERIC(20, 2) NOT NULL,             -- Always >= 0 (abs of bval/sval)
    gross_value      NUMERIC(20, 2),                      -- From bvalv/svalv
    avg_price        NUMERIC(14, 4) NOT NULL,             -- netbs_buy_avg_price / netbs_sell_avg_price
    freq             INT,                                 -- Transaction frequency
    transaction_type VARCHAR(32) NOT NULL DEFAULT 'TRANSACTION_TYPE_NET',
    market_board     VARCHAR(32) NOT NULL DEFAULT 'MARKET_BOARD_REGULER',
    investor_type    VARCHAR(32) NOT NULL DEFAULT 'INVESTOR_TYPE_ALL',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (trade_date, ticker, broker_code, side, transaction_type, market_board, investor_type)
);

CREATE INDEX IF NOT EXISTS idx_broksum_ticker_date
    ON fact_broker_summaries (ticker, trade_date DESC);

CREATE INDEX IF NOT EXISTS idx_broksum_date_side
    ON fact_broker_summaries (trade_date DESC, side);

-- 5. Fact: Order Book Snapshots (Snapshot Header)
CREATE TABLE IF NOT EXISTS fact_orderbook_snapshots (
    id            BIGSERIAL PRIMARY KEY,
    ticker        VARCHAR(10) NOT NULL REFERENCES dim_tickers(ticker),
    trade_date    DATE NOT NULL,
    captured_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_price    NUMERIC(14, 2),
    prev_close    NUMERIC(14, 2),
    total_bid_lot BIGINT,
    total_ask_lot BIGINT
);

CREATE INDEX IF NOT EXISTS idx_ob_snapshots_ticker_time
    ON fact_orderbook_snapshots (ticker, captured_at DESC);

-- 6. Fact: Order Book Levels (Bid/Offer Price Ladder)
CREATE TABLE IF NOT EXISTS fact_orderbook_levels (
    snapshot_id BIGINT NOT NULL REFERENCES fact_orderbook_snapshots(id) ON DELETE CASCADE,
    side        VARCHAR(3) NOT NULL CHECK (side IN ('BID', 'ASK')),
    level_rank  SMALLINT NOT NULL,                        -- 1 = best bid/offer
    price       NUMERIC(14, 2) NOT NULL,
    volume_lot  BIGINT NOT NULL,
    queue_count INT,                                      -- Order count at price level
    PRIMARY KEY (snapshot_id, side, level_rank)
);
