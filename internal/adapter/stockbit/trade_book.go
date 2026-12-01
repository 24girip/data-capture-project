package stockbit

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"stockbit-capture/internal/domain"
)

type TradeBookFetcher interface {
	FetchTradeBook(ctx context.Context, token string, job domain.CaptureJob) ([]byte, error)
}

func (c *Client) FetchTradeBook(ctx context.Context, token string, job domain.CaptureJob) ([]byte, error) {
	ticker := strings.ToUpper(strings.TrimSpace(job.Ticker))
	if ticker == "" {
		return nil, fmt.Errorf("ticker cannot be empty")
	}

	u, err := url.Parse(c.tradeBookURL)
	if err != nil {
		return nil, fmt.Errorf("parse trade book url: %w", err)
	}

	q := u.Query()
	q.Set("symbol", ticker)
	q.Set("group_by", "GROUP_BY_PRICE")
	q.Set("time_interval", "10m")
	q.Set("mode", "TRADE_BOOK_MODE_OVERALL")
	if !job.UseLatestPeriod && !job.TradeDate.IsZero() {
		q.Set("date", job.TradeDate.Format("2006-01-02"))
	}
	u.RawQuery = q.Encode()

	return c.doGET(ctx, u.String(), token)
}
