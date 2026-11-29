package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

type Config struct {
	DatabaseURL           string
	StockbitAccessToken   string
	StockbitRefreshToken  string
	StockbitRefreshURL    string
	BroksumBaseURL        string
	BroksumBackfillPeriod string
	BrokerListURL         string
	BrokerActivityBaseURL string
	BroksumLimit          int
	BroksumTxType         string
	BroksumMarketBoard    string
	BroksumInvestorType   string
	OrderBookURLTemplate  string
	Workers                 int
	BatchSize               int
	RateLimitRPS            float64
	JitterMinMS             int
	JitterMaxMS             int
	MaxRetries              int
	SoftThrottleCooldownSec int
	HTTPTimeout             time.Duration
	WebAddr                 string
	MarketHolidays          map[string]struct{}
}

// Load reads .env if present (ignoring absence) and resolves environment configuration.
func Load() (*Config, error) {
	_ = godotenv.Load()

	limit := envInt("BROKSUM_LIMIT", 100)
	if limit <= 0 {
		return nil, fmt.Errorf("BROKSUM_LIMIT must be > 0, got %d", limit)
	}

	workers := envInt("WORKERS", 7)
	if workers <= 0 {
		workers = 1
	}

	batchSize := envInt("BATCH_SIZE", 10)
	if batchSize <= 0 {
		batchSize = 1
	}

	jitterMin := envInt("JITTER_MIN_MS", 30)
	jitterMax := envInt("JITTER_MAX_MS", 100)
	if jitterMax < jitterMin {
		jitterMax = jitterMin
	}

	cooldownSec := envInt("SOFT_THROTTLE_COOLDOWN_SEC", 22)
	if cooldownSec < 1 {
		cooldownSec = 1
	}

	holidays := make(map[string]struct{})
	for _, part := range strings.Split(os.Getenv("MARKET_HOLIDAYS"), ",") {
		p := strings.TrimSpace(part)
		if p != "" {
			holidays[p] = struct{}{}
		}
	}

	return &Config{
		DatabaseURL:           envStr("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/stockbit_capture?sslmode=disable"),
		StockbitAccessToken:   strings.TrimSpace(os.Getenv("STOCKBIT_ACCESS_TOKEN")),
		StockbitRefreshToken:  strings.TrimSpace(os.Getenv("STOCKBIT_REFRESH_TOKEN")),
		StockbitRefreshURL:    strings.TrimSpace(os.Getenv("STOCKBIT_REFRESH_URL")),
		BroksumBaseURL:          envStr("STOCKBIT_BROKSUM_BASE_URL", "https://exodus.stockbit.com/marketdetectors"),
		BroksumBackfillPeriod:   strings.TrimSpace(os.Getenv("STOCKBIT_BROKSUM_BACKFILL_PERIOD")),
		BrokerListURL:           envStr("STOCKBIT_BROKER_LIST_URL", "https://exodus.stockbit.com/findata-view/marketdetectors/brokers"),
		BrokerActivityBaseURL:   envStr("STOCKBIT_BROKER_ACTIVITY_BASE_URL", "https://exodus.stockbit.com/findata-view/marketdetectors/activity"),
		BroksumLimit:            limit,
		BroksumTxType:           envStr("BROKSUM_TRANSACTION_TYPE", "TRANSACTION_TYPE_NET"),
		BroksumMarketBoard:      envStr("BROKSUM_MARKET_BOARD", "MARKET_BOARD_REGULER"),
		BroksumInvestorType:     envStr("BROKSUM_INVESTOR_TYPE", "INVESTOR_TYPE_ALL"),
		OrderBookURLTemplate:    envStr("ORDERBOOK_ENDPOINT_TEMPLATE", "https://exodus.stockbit.com/company-price-feed/v2/orderbook/companies/{TICKER}"),
		Workers:                 workers,
		BatchSize:               batchSize,
		RateLimitRPS:            envFloat("RATE_LIMIT_RPS", 6.0),
		JitterMinMS:             jitterMin,
		JitterMaxMS:             jitterMax,
		MaxRetries:              envInt("MAX_RETRIES", 3),
		SoftThrottleCooldownSec: cooldownSec,
		HTTPTimeout:             time.Duration(envInt("HTTP_TIMEOUT_SEC", 15)) * time.Second,
		WebAddr:               envStr("WEB_ADDR", ":8080"),
		MarketHolidays:        holidays,
	}, nil
}

func envStr(key, def string) string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	return v
}

func envInt(key string, def int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func envFloat(key string, def float64) float64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return def
	}
	return f
}
