# Stockbit IDX Data Capture Service

A single-binary Go CLI and embedded HTMX Web Dashboard for capturing Indonesia Stock Exchange (IDX) market microstructure data from Stockbit into a PostgreSQL Data Warehouse:

- **Broker Summary (`fact_broker_summaries`)** — fast broker-centric full-market daily & historical capture (~20s/day) plus targeted ticker mode (`gross_value` & `freq`).
- **Trade Book (`fact_trade_books`)** — aggregated price-level buy/sell/pre-open/post-close diary, captured eagerly for Top-N tickers by turnover and lazy-loaded on demand for long-tail stocks.
- **Order Book (`fact_orderbook_snapshots`, `fact_orderbook_levels`)** — point-in-time 10-level bid/ask ladders with session metadata (OHLC, ARA/ARB, foreign flow, IEP/IEV), plus live auto-polling cards in the web UI.
- **Done Details / Running Trade (`fact_done_details`)** — on-demand tick-by-tick matched tape (`HAKA`/`HAKI`, buyer/seller broker codes) via CLI or the Web UI tape queue.

---

## Prerequisites

- **Go 1.26+**
- **PostgreSQL 14+**
- A valid Stockbit Bearer JWT (`STOCKBIT_ACCESS_TOKEN` in `.env`, CLI `token set`, or `/token` in the Web UI).

---

## Quick Start

1. **Configure `.env`:**
   ```powershell
   Copy-Item .env.example .env
   ```
   Set `DATABASE_URL` and `STOCKBIT_ACCESS_TOKEN` (optional if you set the token via CLI or `/token`).

2. **Build, migrate, and import IDX master tickers:**
   ```powershell
   go build -o stockbit-capture.exe ./cmd/stockbit-capture
   .\stockbit-capture.exe migrate
   .\stockbit-capture.exe tickers import --file .\tickers.csv
   ```

3. **Set or verify your Stockbit JWT session:**
   ```powershell
   .\stockbit-capture.exe token set --access "<JWT>"
   .\stockbit-capture.exe token status
   ```

4. **Run a post-market capture or start the Web Dashboard:**
   ```powershell
   # Unified post-market capture: Phase 1 Broksum -> Phase 2 Top-N Trade Book -> Phase 3 Order Book
   .\stockbit-capture.exe capture

   # Start Web GUI at http://localhost:8080
   .\stockbit-capture.exe serve --addr :8080
   ```

---

## Configuration (`.env`)

`stockbit-capture` loads `.env` from the current working directory first, then falls back to the directory containing the executable.

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | `postgres://postgres:postgres@localhost:5432/stockbit_capture?sslmode=disable` | PostgreSQL connection string |
| `STOCKBIT_ACCESS_TOKEN` | *(empty)* | Optional fallback JWT seeded into `etl_auth_sessions` |
| `STOCKBIT_REFRESH_TOKEN` | *(empty)* | Optional refresh token |
| `STOCKBIT_REFRESH_URL` | *(empty)* | Optional auth refresh endpoint |
| `BROKSUM_LIMIT` | `100` | Max brokers fetched per side (`100`+ prevents UI truncation at 25) |
| `BROKSUM_TRANSACTION_TYPE` | `TRANSACTION_TYPE_NET` | `TRANSACTION_TYPE_NET` or `TRANSACTION_TYPE_GROSS` |
| `BROKSUM_MARKET_BOARD` | `MARKET_BOARD_REGULER` | IDX market board filter |
| `BROKSUM_INVESTOR_TYPE` | `INVESTOR_TYPE_ALL` | Investor type filter |
| `ORDERBOOK_ENDPOINT_TEMPLATE` | `https://exodus.stockbit.com/company-price-feed/v2/orderbook/companies/{TICKER}` | Order Book endpoint template |
| `ORDERBOOK_LIVE_POLL_SEC` | `5` | Live Order Book card refresh interval (s) in Web UI |
| `ORDERBOOK_SNAPSHOT_SAVE_SEC` | `60` | Periodic snapshot persistence interval (s) during live polling |
| `TRADE_BOOK_ENDPOINT_URL` | `https://exodus.api.stockbit.com/order-trade/trade-book` | Trade Book endpoint |
| `TRADE_BOOK_RPS` | `8.5` | Initial Trade Book requests per second before step-down |
| `TRADE_BOOK_TOP_N` | `200` | Top-N tickers by daily turnover for eager Phase 2 Trade Book (`0` = all traded) |
| `TRADE_BOOK_WAIT_ON_QUOTA` | `false` | `false`: pause Phase 2 as `PENDING` on `2 req/min` degraded quota; `true`: switch to `32s` single-worker drip mode |
| `DONE_DETAIL_ENDPOINT_URL` | `https://exodus.api.stockbit.com/order-trade/running-trade` | Running Trade endpoint |
| `DONE_DETAIL_LIMIT` | `100` | Rows per Running Trade page (max `100`) |
| `DONE_DETAIL_SORT` | `DESC` | Running Trade sort direction |
| `DONE_DETAIL_ORDER_BY` | `RUNNING_TRADE_ORDER_BY_TIME` | Running Trade sort field |
| `WORKERS` | `7` | Concurrent worker goroutines |
| `BATCH_SIZE` | `10` | Items flushed per PostgreSQL write transaction |
| `RATE_LIMIT_RPS` | `6.0` | Shared token-bucket RPS for Broksum & Order Book |
| `JITTER_MIN_MS` / `JITTER_MAX_MS` | `30` / `100` | Random per-request delay bounds (ms) |
| `MAX_RETRIES` | `3` | Retry attempts for `5xx`, network errors, or retryable upstream failures |
| `SOFT_THROTTLE_COOLDOWN_SEC` | `22` | Coordinated cooldown (s) when Stockbit soft-throttles responses |
| `HTTP_TIMEOUT_SEC` | `15` | HTTP request timeout (s) |
| `WEB_ADDR` | `:8080` | Web GUI HTTP listen address |
| `MARKET_HOLIDAYS` | *(empty)* | Comma-separated `YYYY-MM-DD` IDX holidays to skip during planning & market-hours checks |

---

## CLI Usage

### Unified Post-Market Capture (`capture`)
Runs **Phase 1** (fast broker-mode Broksum) -> **Phase 2** (Top-N Trade Book) -> **Phase 3** (Order Book snapshot for all active tickers):
```powershell
.\stockbit-capture.exe capture
.\stockbit-capture.exe capture --date 2026-12-01 --trade-book-top 200
.\stockbit-capture.exe capture --skip-trade-book
.\stockbit-capture.exe capture --trade-book-wait   # keep crawling at 2 req/min if Trade Book quota is degraded
```
- `--trade-book-top` defaults to `-1` (uses `TRADE_BOOK_TOP_N`, default `200`; pass `0` for all traded tickers).
- If Stockbit degrades Trade Book to its `2 req/min` tier and `--trade-book-wait` is not set, Phase 2 pauses cleanly (leaving remaining tickers `PENDING`) and immediately proceeds to Phase 3 Order Book.

### Broker Summary & Trade Book (`broksum`)
```powershell
# Daily capture (resolves latest published IDX trade date when --date is omitted)
.\stockbit-capture.exe broksum daily
.\stockbit-capture.exe broksum daily --date 2026-12-01 --trade-book-top 200
.\stockbit-capture.exe broksum daily --skip-trade-book
.\stockbit-capture.exe broksum daily --trade-book-wait

# Historical backfill (auto uses fast broker mode ~20s/day; ticker mode when --tickers is set)
.\stockbit-capture.exe broksum backfill --from 2026-11-01 --to 2026-12-01 --workers 6
.\stockbit-capture.exe broksum backfill --from 2026-11-18 --to 2026-11-18 --tickers BBCA,BBRI --recheck-zero --workers 2

# Retry FAILED Broksum and Trade Book checkpoints from etl_capture_logs
.\stockbit-capture.exe broksum retry
.\stockbit-capture.exe broksum retry --date 2026-11-03 --trade-book-wait
```

### Order Book (`orderbook`)
```powershell
# One-shot snapshot (pass --ignore-market-hours outside IDX trading sessions)
.\stockbit-capture.exe orderbook capture --tickers BBCA,BBRI,BUMI --ignore-market-hours
.\stockbit-capture.exe orderbook capture --all --ignore-market-hours

# Live polling during IDX hours (Mon-Thu 08:45-12:00 & 13:30-16:15 WIB; Fri 08:45-11:30 & 14:00-16:15 WIB)
.\stockbit-capture.exe orderbook capture --all --interval 60s --workers 5

# Offline deterministic mock capture
.\stockbit-capture.exe orderbook capture --tickers BUMI,BMRI,BBCA --ignore-market-hours --mock
```

### Done Details / Running Trade (`done-detail`)
Targeted tick-by-tick tape capture (Stockbit retains today + previous trading day `T-1`):
```powershell
.\stockbit-capture.exe done-detail capture --tickers BBCA,BUMI
.\stockbit-capture.exe done-detail capture --tickers BBCA --date 2026-11-30
.\stockbit-capture.exe done-detail capture --tickers BBCA --mock
```

### Terminal Status Legend
- `DONE`: Non-zero rows captured.
- `ZERO`: Confirmed zero-trade ticker (`row_count = 0`).
- `WAIT` / `RETRY`: Coordinated rate-limit cooldown or transient retry.
- `PAUSE`: Trade Book fast quota exhausted (`2 req/min` degraded tier); remaining jobs left `PENDING`.
- `DRIP`: Switched to single-worker `32s` drip mode (`--trade-book-wait`).
- `FAIL`: Exhausted retries or HTTP 4xx (confirmed HTTP `404` symbols are automatically marked `is_active = FALSE` in `dim_tickers`).
- `[DB]`: Batch flushed to PostgreSQL.

---

## Trade Book Rate-Limit Resilience

Stockbit's Trade Book endpoint (`order-trade/trade-book`) enforces a separate backend soft-throttle (returning `HTTP 200` with empty `book: []` and blank `date: ""`) once an account exhausts its fast daily budget (~600 requests), degrading the account to **2 requests per server clock-minute**.

To handle this without retry storms or false `FAILED` checkpoints:
- **Top-N + Lazy Load:** `capture` and `broksum daily` default to `TRADE_BOOK_TOP_N=200` (ranked by daily IDR turnover), keeping daily runs well within the fast budget while `/done-details` automatically lazy-loads any uncaptured long-tail ticker on demand.
- **Half-Open Probe Gate:** `WaitProbe` re-checks cooldown state after rate-limiter waits so queued workers cannot leak into an active cooldown.
- **Hybrid Quota Handling:** On detecting degraded `2 req/min` throttling, Phase 2 either pauses gracefully as `PENDING` (default) or drops to single-worker `32s` drip pacing (`--trade-book-wait` / `TRADE_BOOK_WAIT_ON_QUOTA=true`).

---

## Web Dashboard (`serve`)

Start the server (`.\stockbit-capture.exe serve --addr :8080`) and open `http://localhost:8080`:

- **Dashboard (`/`):** KPI summary, recent per-date capture progress, top net-buy/sell market overview, and emitter net-flow trend.
- **Broker Summary (`/broksum`):** Side-by-side buyer/seller broker breakdown, date selector, broker-type & side filtering, and sortable columns.
- **Done Details & Trade Book (`/done-details`):** Aggregated Trade Book price-level diary (with automatic on-demand lazy loading for long-tail stocks) plus an interactive background queue to load full tick-by-tick Running Trade tape (`T` and `T-1`).
- **Order Book (`/orderbook`):** Multi-ticker live auto-polling Order Book cards (with pin-to-DB snapshot action) and historical time-travel ladder replay.
- **Command Runner (`/commands`):** Execute `capture`, `broksum daily`, `broksum backfill`, `broksum retry`, `orderbook capture`, or `migrate` from the browser with live per-worker tiles, log tailing, cancellation, and `--skip-trade-book` / `--trade-book-wait` toggles.
- **Logs (`/logs`), Tickers (`/tickers`), Token (`/token`):** Filterable/sortable `etl_capture_logs` viewer, `dim_tickers` directory, and Stockbit JWT management.

---

## Database Schema (PostgreSQL DWH)

Applied idempotently via `stockbit-capture migrate` (`migrations/001`–`004`):

| Table | Role |
| :--- | :--- |
| `dim_tickers` | Master IDX ticker list (`ticker`, `company_name`, `is_active`, `listed_date`) |
| `etl_auth_sessions` | Stored Stockbit JWT access/refresh tokens and expiry metadata |
| `etl_capture_logs` | Resumable checkpoint ledger (`PENDING` / `DONE` / `FAILED`) per `(trade_date, ticker, data_type)` |
| `fact_broker_summaries` | Daily broker buy/sell lots, gross shares, values, average prices, and frequencies |
| `fact_trade_books` | Aggregated price-level buy/sell/pre-open/post-close diary per `(trade_date, ticker, price)` |
| `fact_done_details` | Tick-by-tick Running Trade executions (`HAKA`/`HAKI`, buyer/seller brokers & types) |
| `fact_orderbook_snapshots` | Order Book snapshot headers with OHLC, ARA/ARB, volume/value, foreign flow, and IEP/IEV |
| `fact_orderbook_levels` | 10-level `BID`/`ASK` price ladders linked to `fact_orderbook_snapshots` |

---

## Development & Testing

```powershell
go test ./...
go build -o stockbit-capture.exe ./cmd/stockbit-capture
```
