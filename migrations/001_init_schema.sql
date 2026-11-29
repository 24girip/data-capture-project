-- 1. Master Tickers (~979 IDX equities)
CREATE TABLE IF NOT EXISTS master_tickers (
    ticker       VARCHAR(10) PRIMARY KEY,
    company_name TEXT,
    is_active    BOOLEAN NOT NULL DEFAULT TRUE,
    listed_date  DATE,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Auth Sessions (Stores Stockbit tokens outside .env)
CREATE TABLE IF NOT EXISTS auth_sessions (
    provider      VARCHAR(32) PRIMARY KEY DEFAULT 'stockbit',
    access_token  TEXT NOT NULL,
    refresh_token TEXT,
    expires_at    TIMESTAMPTZ,
    status        VARCHAR(16) NOT NULL DEFAULT 'ACTIVE', -- ACTIVE | EXPIRED
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 3. Capture Logs / Permanent Checkpoint Ledger
CREATE TABLE IF NOT EXISTS capture_logs (
    trade_date    DATE NOT NULL,
    ticker        VARCHAR(10) NOT NULL REFERENCES master_tickers(ticker),
    data_type     VARCHAR(20) NOT NULL DEFAULT 'BROKSUM', -- BROKSUM | ORDERBOOK
    status        VARCHAR(16) NOT NULL,                   -- PENDING | DONE | FAILED
    attempt_count INT NOT NULL DEFAULT 0,
    row_count     INT NOT NULL DEFAULT 0,
    error_message TEXT,
    captured_at   TIMESTAMPTZ,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (trade_date, ticker, data_type)
);

CREATE INDEX IF NOT EXISTS idx_capture_logs_status_date
    ON capture_logs (data_type, status, trade_date DESC);

-- 4. Broker Summaries (Core Analytical Fact Table)
CREATE TABLE IF NOT EXISTS broker_summaries (
    trade_date       DATE NOT NULL,
    ticker           VARCHAR(10) NOT NULL REFERENCES master_tickers(ticker),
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
    ON broker_summaries (ticker, trade_date DESC);

CREATE INDEX IF NOT EXISTS idx_broksum_date_side
    ON broker_summaries (trade_date DESC, side);

-- 5. Order Book Snapshots (Snapshot Header)
CREATE TABLE IF NOT EXISTS orderbook_snapshots (
    id            BIGSERIAL PRIMARY KEY,
    ticker        VARCHAR(10) NOT NULL REFERENCES master_tickers(ticker),
    trade_date    DATE NOT NULL,
    captured_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_price    NUMERIC(14, 2),
    prev_close    NUMERIC(14, 2),
    total_bid_lot BIGINT,
    total_ask_lot BIGINT
);

CREATE INDEX IF NOT EXISTS idx_ob_snapshots_ticker_time
    ON orderbook_snapshots (ticker, captured_at DESC);

-- 6. Order Book Levels (Bid/Offer Price Ladder)
CREATE TABLE IF NOT EXISTS orderbook_levels (
    snapshot_id BIGINT NOT NULL REFERENCES orderbook_snapshots(id) ON DELETE CASCADE,
    side        VARCHAR(3) NOT NULL CHECK (side IN ('BID', 'ASK')),
    level_rank  SMALLINT NOT NULL,                        -- 1 = best bid/offer
    price       NUMERIC(14, 2) NOT NULL,
    volume_lot  BIGINT NOT NULL,
    queue_count INT,                                      -- Order count at price level
    PRIMARY KEY (snapshot_id, side, level_rank)
);
