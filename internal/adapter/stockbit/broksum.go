package stockbit

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"stockbit-capture/internal/domain"
)

type BroksumFetcher interface {
	FetchBroksum(ctx context.Context, token string, job domain.CaptureJob) ([]byte, error)
}

type BrokerActivityFetcher interface {
	FetchBrokerList(ctx context.Context, token string) ([]string, error)
	FetchBrokerActivity(ctx context.Context, token, brokerCode string, tradeDate time.Time) ([]byte, error)
}

func (c *Client) FetchBroksum(ctx context.Context, token string, job domain.CaptureJob) ([]byte, error) {
	ticker := strings.ToUpper(strings.TrimSpace(job.Ticker))
	if ticker == "" {
		return nil, fmt.Errorf("ticker cannot be empty")
	}

	endpoint := fmt.Sprintf("%s/%s", c.broksumBaseURL, url.PathEscape(ticker))
	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, fmt.Errorf("parse broksum url: %w", err)
	}

	q := u.Query()
	q.Set("transaction_type", c.txType)
	q.Set("market_board", c.marketBoard)
	q.Set("investor_type", c.investorType)
	q.Set("limit", strconv.Itoa(c.broksumLimit))

	if job.UseLatestPeriod {
		q.Set("period", "BROKER_SUMMARY_PERIOD_LATEST")
	} else {
		dateStr := job.TradeDate.Format("2006-01-02")
		q.Set("from", dateStr)
		q.Set("to", dateStr)
		if c.backfillPeriod != "" {
			q.Set("period", c.backfillPeriod)
		}
	}
	u.RawQuery = q.Encode()

	return c.doGET(ctx, u.String(), token)
}

func (c *Client) FetchBrokerList(ctx context.Context, token string) ([]string, error) {
	u, err := url.Parse(c.brokerListURL)
	if err != nil {
		return nil, fmt.Errorf("parse broker list url: %w", err)
	}
	q := u.Query()
	q.Set("page", "1")
	q.Set("limit", "200")
	u.RawQuery = q.Encode()

	raw, err := c.doGET(ctx, u.String(), token)
	if err != nil {
		return nil, err
	}

	var resp struct {
		Data []struct {
			Code string `json:"code"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("unmarshal broker list: %w", err)
	}

	seen := make(map[string]struct{}, len(resp.Data))
	codes := make([]string, 0, len(resp.Data))
	for _, b := range resp.Data {
		code := strings.ToUpper(strings.TrimSpace(b.Code))
		if code == "" {
			continue
		}
		if _, exists := seen[code]; exists {
			continue
		}
		seen[code] = struct{}{}
		codes = append(codes, code)
	}
	sort.Strings(codes)
	if len(codes) == 0 {
		return nil, fmt.Errorf("broker list returned 0 broker codes")
	}
	return codes, nil
}

func (c *Client) FetchBrokerActivity(ctx context.Context, token, brokerCode string, tradeDate time.Time) ([]byte, error) {
	code := strings.ToUpper(strings.TrimSpace(brokerCode))
	if code == "" {
		return nil, fmt.Errorf("broker code cannot be empty")
	}

	endpoint := fmt.Sprintf("%s/%s/detail", c.brokerActivityBaseURL, url.PathEscape(code))
	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, fmt.Errorf("parse broker activity url: %w", err)
	}

	q := u.Query()
	q.Set("page", "1")
	q.Set("limit", "1000")
	if tradeDate.IsZero() {
		q.Set("period", "BROKER_SUMMARY_PERIOD_LATEST")
	} else {
		dateStr := tradeDate.Format("2006-01-02")
		q.Set("from", dateStr)
		q.Set("to", dateStr)
	}
	q.Set("transaction_type", c.txType)
	q.Set("market_board", c.marketBoard)
	q.Set("investor_type", c.investorType)
	u.RawQuery = q.Encode()

	return c.doGET(ctx, u.String(), token)
}

// FetchLatestBroksumDate resolves the latest published IDX broker-summary trade date
// via the unthrottled broker activity endpoint using PERIOD_LATEST.
func (c *Client) FetchLatestBroksumDate(ctx context.Context, token string) (time.Time, error) {
	var lastErr error
	for _, broker := range []string{"AK", "YP"} {
		raw, err := c.FetchBrokerActivity(ctx, token, broker, time.Time{})
		if err != nil {
			lastErr = err
			continue
		}
		var env struct {
			Data struct {
				From string `json:"from"`
			} `json:"data"`
		}
		if err := json.Unmarshal(raw, &env); err != nil {
			lastErr = fmt.Errorf("parse latest broksum date (%s): %w", broker, err)
			continue
		}
		fromStr := strings.TrimSpace(env.Data.From)
		if fromStr == "" {
			lastErr = fmt.Errorf("latest broksum date empty for broker %s", broker)
			continue
		}
		parsed, err := time.Parse("2006-01-02", fromStr)
		if err != nil {
			lastErr = fmt.Errorf("parse latest broksum date %q (%s): %w", fromStr, broker, err)
			continue
		}
		return parsed, nil
	}
	if lastErr != nil {
		return time.Time{}, lastErr
	}
	return time.Time{}, fmt.Errorf("failed to resolve latest broksum date")
}
