-- 8. Fact: Trade Book (Aggregated Price Diary per Ticker & Trade Date)
CREATE TABLE IF NOT EXISTS fact_trade_books (
    trade_date       DATE NOT NULL,
    ticker           VARCHAR(10) NOT NULL REFERENCES dim_tickers(ticker),
    price            NUMERIC(14, 2) NOT NULL,
    prev_close       NUMERIC(14, 2) NOT NULL DEFAULT 0,
    buy_lot          NUMERIC(14, 2) NOT NULL DEFAULT 0,
    buy_freq         INT NOT NULL DEFAULT 0,
    buy_value        NUMERIC(20, 2) NOT NULL DEFAULT 0,
    sell_lot         NUMERIC(14, 2) NOT NULL DEFAULT 0,
    sell_freq        INT NOT NULL DEFAULT 0,
    sell_value       NUMERIC(20, 2) NOT NULL DEFAULT 0,
    pre_open_lot     NUMERIC(14, 2) NOT NULL DEFAULT 0,
    pre_open_freq    INT NOT NULL DEFAULT 0,
    pre_open_value   NUMERIC(20, 2) NOT NULL DEFAULT 0,
    post_close_lot   NUMERIC(14, 2) NOT NULL DEFAULT 0,
    post_close_freq  INT NOT NULL DEFAULT 0,
    post_close_value NUMERIC(20, 2) NOT NULL DEFAULT 0,
    total_lot        NUMERIC(14, 2) NOT NULL DEFAULT 0,
    total_freq       INT NOT NULL DEFAULT 0,
    total_value      NUMERIC(20, 2) NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (trade_date, ticker, price)
);

CREATE INDEX IF NOT EXISTS idx_trade_books_ticker_date
    ON fact_trade_books (ticker, trade_date DESC, price DESC);
