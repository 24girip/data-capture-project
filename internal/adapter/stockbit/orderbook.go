package stockbit

import (
	"context"
	"fmt"
	"net/url"
	"strings"
)

type OrderBookProvider interface {
	FetchOrderBook(ctx context.Context, token, ticker string) ([]byte, error)
}

func (c *Client) FetchOrderBook(ctx context.Context, token, ticker string) ([]byte, error) {
	code := strings.ToUpper(strings.TrimSpace(ticker))
	if code == "" {
		return nil, fmt.Errorf("ticker cannot be empty")
	}
	endpoint := strings.ReplaceAll(c.orderbookTemplate, "{TICKER}", url.PathEscape(code))
	return c.doGET(ctx, endpoint, token)
}
