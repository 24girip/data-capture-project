-- 7. Fact: Done Details / Running Trade (Tick-by-Tick Matched Executions)
CREATE TABLE IF NOT EXISTS fact_done_details (
    trade_date     DATE NOT NULL,
    ticker         VARCHAR(10) NOT NULL REFERENCES dim_tickers(ticker),
    trade_number   VARCHAR(64) NOT NULL,
    trade_time     TIME NOT NULL,
    price          NUMERIC(14, 2) NOT NULL,
    lot            NUMERIC(14, 2) NOT NULL,
    value          NUMERIC(20, 2) NOT NULL,
    change_text    VARCHAR(32) NOT NULL DEFAULT '',
    action         VARCHAR(16) NOT NULL DEFAULT 'OTHER', -- BUY (HAKA) | SELL (HAKI) | OTHER
    market_board   VARCHAR(16) NOT NULL DEFAULT 'RG',    -- RG | TN | NG
    buyer_broker   VARCHAR(10) NOT NULL DEFAULT '',
    buyer_type     VARCHAR(20) NOT NULL DEFAULT '',      -- Asing | Lokal | Pemerintah
    seller_broker  VARCHAR(10) NOT NULL DEFAULT '',
    seller_type    VARCHAR(20) NOT NULL DEFAULT '',      -- Asing | Lokal | Pemerintah
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (trade_date, ticker, trade_number)
);

CREATE INDEX IF NOT EXISTS idx_done_details_ticker_date_time
    ON fact_done_details (ticker, trade_date DESC, trade_time DESC, trade_number DESC);

CREATE INDEX IF NOT EXISTS idx_done_details_buyer
    ON fact_done_details (ticker, trade_date DESC, buyer_broker)
    WHERE buyer_broker <> '';

CREATE INDEX IF NOT EXISTS idx_done_details_seller
    ON fact_done_details (ticker, trade_date DESC, seller_broker)
    WHERE seller_broker <> '';

ALTER TABLE fact_done_details
    ALTER COLUMN lot TYPE NUMERIC(14, 2);
