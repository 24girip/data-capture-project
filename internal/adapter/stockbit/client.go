package stockbit

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"stockbit-capture/internal/config"
	"stockbit-capture/internal/domain"
)

const defaultUserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36"

type HTTPDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

type Client struct {
	doer                  HTTPDoer
	broksumBaseURL        string
	backfillPeriod        string
	brokerListURL         string
	brokerActivityBaseURL string
	broksumLimit          int
	txType                string
	marketBoard           string
	investorType          string
	orderbookTemplate     string
	tradeBookURL          string
	doneDetailURL         string
	doneDetailLimit       int
	doneDetailSort        string
	doneDetailOrderBy     string
}

func NewClient(cfg *config.Config, doer HTTPDoer) *Client {
	if doer == nil {
		timeout := 15 * time.Second
		if cfg != nil && cfg.HTTPTimeout > 0 {
			timeout = cfg.HTTPTimeout
		}
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.MaxIdleConns = 64
		tr.MaxIdleConnsPerHost = 32
		tr.MaxConnsPerHost = 32
		tr.IdleConnTimeout = 90 * time.Second
		doer = &http.Client{Timeout: timeout, Transport: tr}
	}

	limit := 100
	if cfg != nil && cfg.BroksumLimit > 0 {
		limit = cfg.BroksumLimit
	}

	c := &Client{
		doer:                  doer,
		broksumBaseURL:        "https://exodus.stockbit.com/marketdetectors",
		brokerListURL:         "https://exodus.stockbit.com/findata-view/marketdetectors/brokers",
		brokerActivityBaseURL: "https://exodus.stockbit.com/findata-view/marketdetectors/activity",
		broksumLimit:          limit,
		txType:                "TRANSACTION_TYPE_NET",
		marketBoard:           "MARKET_BOARD_REGULER",
		investorType:          "INVESTOR_TYPE_ALL",
		orderbookTemplate:     "https://exodus.stockbit.com/company-price-feed/v2/orderbook/companies/{TICKER}",
		tradeBookURL:          "https://exodus.api.stockbit.com/order-trade/trade-book",
		doneDetailURL:         "https://exodus.api.stockbit.com/order-trade/running-trade",
		doneDetailLimit:       100,
		doneDetailSort:        "DESC",
		doneDetailOrderBy:     "RUNNING_TRADE_ORDER_BY_TIME",
	}
	if cfg != nil {
		if cfg.BroksumBaseURL != "" {
			c.broksumBaseURL = strings.TrimRight(cfg.BroksumBaseURL, "/")
		}
		c.backfillPeriod = cfg.BroksumBackfillPeriod
		if cfg.BrokerListURL != "" {
			c.brokerListURL = strings.TrimRight(cfg.BrokerListURL, "/")
		}
		if cfg.BrokerActivityBaseURL != "" {
			c.brokerActivityBaseURL = strings.TrimRight(cfg.BrokerActivityBaseURL, "/")
		}
		if cfg.BroksumTxType != "" {
			c.txType = cfg.BroksumTxType
		}
		if cfg.BroksumMarketBoard != "" {
			c.marketBoard = cfg.BroksumMarketBoard
		}
		if cfg.BroksumInvestorType != "" {
			c.investorType = cfg.BroksumInvestorType
		}
		if cfg.OrderBookURLTemplate != "" {
			c.orderbookTemplate = cfg.OrderBookURLTemplate
		}
		if cfg.TradeBookURL != "" {
			c.tradeBookURL = strings.TrimRight(cfg.TradeBookURL, "/")
		}
		if cfg.DoneDetailURL != "" {
			c.doneDetailURL = strings.TrimRight(cfg.DoneDetailURL, "/")
		}
		if cfg.DoneDetailLimit > 0 {
			c.doneDetailLimit = cfg.DoneDetailLimit
		}
		if cfg.DoneDetailSort != "" {
			c.doneDetailSort = cfg.DoneDetailSort
		}
		if cfg.DoneDetailOrderBy != "" {
			c.doneDetailOrderBy = cfg.DoneDetailOrderBy
		}
	}
	return c
}

func (c *Client) doGET(ctx context.Context, rawURL, token string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}

	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(token))
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Origin", "https://stockbit.com")
	req.Header.Set("Referer", "https://stockbit.com/")

	resp, err := c.doer.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, fmt.Errorf("read response body: %w", err)
	}

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return body, nil
	}

	snippet := truncateBody(body, 500)
	switch {
	case resp.StatusCode == http.StatusUnauthorized:
		return nil, &domain.HTTPStatusError{StatusCode: resp.StatusCode, Body: snippet, Err: domain.ErrUnauthorized}
	case resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusTooManyRequests:
		return nil, &domain.HTTPStatusError{StatusCode: resp.StatusCode, Body: snippet, Err: domain.ErrRateLimited}
	case resp.StatusCode == http.StatusNotFound:
		return nil, &domain.HTTPStatusError{StatusCode: resp.StatusCode, Body: snippet, Err: domain.ErrNotFound}
	case resp.StatusCode >= 500:
		return nil, &domain.HTTPStatusError{StatusCode: resp.StatusCode, Body: snippet, Err: domain.ErrUpstreamFailure}
	default:
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, snippet)
	}
}

func truncateBody(b []byte, maxLen int) string {
	s := strings.Join(strings.Fields(string(b)), " ")
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}
