# Stockbit Data Capture

Single-binary Go modular monolith for capturing IDX equity **Broker Summary (*Broksum*)** and **Order Book** data into **PostgreSQL**, with an embedded **HTML + HTMX Web Dashboard**.

---

## Overview

- **Broker Summary (`broker_summaries`):** Daily per-ticker buying/selling activity by broker (`broker_code`), investor type (`Asing` / `Lokal` / `Pemerintah`), net/gross lot & value (IDR), average price, and trade frequency.
- **Order Book (`orderbook_snapshots`, `orderbook_levels`):** Point-in-time `last_price`, `prev_close`, total bid/ask lots, and 10-level Bid/Offer price ladders.
- **Checkpointing (`capture_logs`):** Tracks every `(trade_date, ticker, data_type)` attempt so backfills and retries resume cleanly without duplicate rows.

---

## Quick Start

**Prerequisites:** Go `1.23+`, PostgreSQL `16+`, and a Stockbit account Bearer JWT (not needed for `--mock` Order Book runs).

1. **Create database & `.env`:**
   ```sql
   CREATE DATABASE stockbit_capture;
   ```
   ```powershell
   Copy-Item .env.example .env
   ```
   Edit `DATABASE_URL` in `.env` if your PostgreSQL credentials differ.

2. **Build, migrate, and seed tickers:**
   ```powershell
   go build -o stockbit-capture.exe ./cmd/stockbit-capture
   .\stockbit-capture.exe migrate
   .\stockbit-capture.exe tickers import --file .\tickers.csv
   ```
   *(On Linux/macOS, omit `.exe`. Use `.\testdata\sample_tickers.csv` for a 5-ticker test.)*

3. **Set your Stockbit Bearer token:**
   Copy the `Authorization: Bearer <JWT>` token from an authenticated Stockbit web session:
   ```powershell
   .\stockbit-capture.exe token set --access "<PASTE_JWT_HERE>"
   .\stockbit-capture.exe token status
   ```
   You can also update tokens anytime via **System → Auth Token** (`/token`) in the Web GUI without restarting.

---

## Configuration (`.env`)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | `postgres://postgres:postgres@localhost:5432/stockbit_capture?sslmode=disable` | PostgreSQL connection string |
| `STOCKBIT_ACCESS_TOKEN` | *(empty)* | Optional fallback JWT seeded into `auth_sessions` on first run |
| `STOCKBIT_REFRESH_TOKEN` | *(empty)* | Optional refresh token |
| `STOCKBIT_REFRESH_URL` | *(empty)* | Optional auth refresh endpoint |
| `BROKSUM_LIMIT` | `100` | Max brokers fetched per side (`100`+ prevents UI truncation at 25) |
| `BROKSUM_TRANSACTION_TYPE` | `TRANSACTION_TYPE_NET` | `TRANSACTION_TYPE_NET` or `TRANSACTION_TYPE_GROSS` |
| `BROKSUM_MARKET_BOARD` | `MARKET_BOARD_REGULER` | IDX board filter |
| `BROKSUM_INVESTOR_TYPE` | `INVESTOR_TYPE_ALL` | Investor filter (`INVESTOR_TYPE_ALL`, etc.) |
| `ORDERBOOK_ENDPOINT_TEMPLATE` | `https://exodus.stockbit.com/company-price-feed/v2/orderbook/companies/{TICKER}` | Live order book endpoint template |
| `WORKERS` | `7` | Concurrent worker goroutines |
| `BATCH_SIZE` | `10` | Tickers flushed per PostgreSQL write transaction |
| `RATE_LIMIT_RPS` | `6.0` | Shared token-bucket requests per second |
| `JITTER_MIN_MS` / `JITTER_MAX_MS` | `30` / `100` | Random per-request delay bounds (ms) |
| `MAX_RETRIES` | `3` | Retry attempts for `429`, `5xx`, network errors, or soft-throttled payloads |
| `SOFT_THROTTLE_COOLDOWN_SEC` | `22` | Coordinated cooldown (s) when Stockbit soft-throttles historical queries |
| `HTTP_TIMEOUT_SEC` | `15` | HTTP request timeout (s) |
| `WEB_ADDR` | `:8080` | Web GUI HTTP listen address |
| `MARKET_HOLIDAYS` | *(empty)* | Comma-separated `YYYY-MM-DD` IDX holidays to skip during backfill |

---

## CLI Usage

### Broker Summary (`broksum`)
```powershell
# Daily capture (defaults to today WIB via PERIOD_LATEST)
.\stockbit-capture.exe broksum daily
.\stockbit-capture.exe broksum daily --date 2026-11-24 --workers 6

# Historical backfill (auto uses fast broker-centric mode for full market: ~20s/day)
.\stockbit-capture.exe broksum backfill --from 2026-08-25 --to 2026-11-24 --workers 6

# Targeted ticker backfill (auto uses ticker mode, capturing gross_value and freq)
.\stockbit-capture.exe broksum backfill --from 2026-11-18 --to 2026-11-18 --tickers BBCA,BBRI --recheck-zero --workers 2

# Retry failed checkpoints
.\stockbit-capture.exe broksum retry
.\stockbit-capture.exe broksum retry --date 2026-11-18
```
- **`--mode auto|broker|ticker`:** `broker` fetches full-market net flow by broker (~20s/day) and preserves any existing `gross_value`/`freq`; `ticker` queries individual symbols (slower due to Stockbit's historical limit, but includes `gross_value` and `freq`).
- **Soft-throttle & 404 handling:** Blank-metadata HTTP 200 responses from Stockbit trigger a coordinated cooldown (`SOFT_THROTTLE_COOLDOWN_SEC`) and retry instead of recording false `0`-row `DONE` entries. Confirmed `HTTP 404` non-equity symbols are automatically set to `is_active = FALSE` in `master_tickers`.

### Order Book (`orderbook`)
```powershell
# Offline mock capture
.\stockbit-capture.exe orderbook capture --tickers BUMI,BMRI,BBCA --ignore-market-hours --mock

# Continuous live polling during IDX market hours (WIB: Mon–Thu 09:00–12:00 & 13:30–16:00, Fri 09:00–11:30 & 14:00–16:00)
.\stockbit-capture.exe orderbook capture --all --interval 60s --workers 5
```

### Terminal Status Legend
- `DONE`: Non-zero rows captured.
- `ZERO`: Confirmed zero-trade ticker (`symbol` and `from`/`to` populated, empty broker lists).
- `WAIT` / `RETRY`: Rate-limit cooldown or transient retry in progress.
- `FAIL`: Exhausted retries or HTTP 4xx.
- `[DB]`: Batch flushed to PostgreSQL.

---

## Web Dashboard (`serve`)

Start the server and open `http://localhost:8080`:
```powershell
.\stockbit-capture.exe serve --addr :8080
```

- **Sidebar (Analytics):**
  - **Dashboard (`/`):** Market KPIs, Top Active & Foreign Flow leaders, Order Book pulse, Checkpoint Progress, and an interactive **Emitter Trend** panel (switch between **Top 5 Flow**, **Foreign Flow**, and **Turnover & VWAP**, or inspect any ticker).
  - **Broker Summary (`/broksum`):** Pick any ticker and date, filter by `Broker Type` / `Broker Code` / `Side`, and sort by `Net Value`, `Net Lot`, `Gross Value`, `Avg Price`, `Frequency`, `Broker Code`, or `Broker Type`.
  - **Order Book (`/orderbook`):** Centered 10-level Bid/Offer ladder with depth imbalance bar, snapshot history selector, and optional 5s auto-refresh.
- **Top-Right System Menu:**
  - **Command Runner (`/commands`):** Run `broksum daily`, `broksum backfill`, `broksum retry`, `orderbook capture`, or `migrate` from the browser with live worker tiles and log tailing.
  - **Capture Logs (`/logs`):** Filter and sort checkpoints by date, data type, status, row count (`Non-Zero` / `Zero`), and ticker.
  - **Master Tickers (`/tickers`):** Search, filter, and sort IDX equities.
  - **Auth Token (`/token`):** Inspect JWT expiry and update tokens live.

---

## Automated Daily Schedule

- **Linux (`cron`, 19:00 WIB Mon–Fri):**
  ```cron
  0 19 * * 1-5 /usr/local/bin/stockbit-capture broksum daily >> /var/log/stockbit-capture.log 2>&1
  ```
- **Windows Task Scheduler:** Schedule `stockbit-capture.exe` with arguments `broksum daily` at `19:00` Mon–Fri, with **Start in** set to the directory containing `.env`.

---

## Troubleshooting

- **`unauthorized: stockbit token expired or invalid` (401):** Workers pause cleanly without marking jobs failed. Paste a fresh JWT in **System → Auth Token** (`/token`) or run `stockbit-capture token set --access "<JWT>"`.
- **`HTTP 404: Perusahaan tidak ditemukan`:** Delisted/non-equity symbols are marked `FAILED` and automatically deactivated (`is_active = FALSE`) in `master_tickers` so future runs skip them.
- **Database connection refused:** Confirm PostgreSQL is running and `DATABASE_URL` in `.env` is correct.
