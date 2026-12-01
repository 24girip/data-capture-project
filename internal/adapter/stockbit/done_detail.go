package stockbit

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type DoneDetailRequest struct {
	Ticker      string
	TradeDate   *time.Time
	TradeNumber string
	Limit       int
	Sort        string
	OrderBy     string
}

type DoneDetailProvider interface {
	FetchDoneDetail(ctx context.Context, token string, req DoneDetailRequest) ([]byte, error)
}

func (c *Client) FetchDoneDetail(ctx context.Context, token string, req DoneDetailRequest) ([]byte, error) {
	ticker := strings.ToUpper(strings.TrimSpace(req.Ticker))
	if ticker == "" {
		return nil, fmt.Errorf("ticker cannot be empty")
	}

	u, err := url.Parse(c.doneDetailURL)
	if err != nil {
		return nil, fmt.Errorf("parse done detail url: %w", err)
	}

	limit := req.Limit
	if limit <= 0 {
		limit = c.doneDetailLimit
	}
	if limit <= 0 {
		limit = 100
	}
	if limit > 100 {
		limit = 100
	}
	sortDir := strings.ToUpper(strings.TrimSpace(req.Sort))
	if sortDir == "" {
		sortDir = c.doneDetailSort
	}
	orderBy := strings.TrimSpace(req.OrderBy)
	if orderBy == "" {
		orderBy = c.doneDetailOrderBy
	}

	q := u.Query()
	q.Set("symbols", ticker)
	q.Set("sort", sortDir)
	q.Set("limit", strconv.Itoa(limit))
	q.Set("order_by", orderBy)
	if req.TradeDate != nil && !req.TradeDate.IsZero() {
		q.Set("date", req.TradeDate.Format("2006-01-02"))
	}
	if tn := strings.TrimSpace(req.TradeNumber); tn != "" {
		q.Set("trade_number", tn)
	}
	u.RawQuery = q.Encode()

	return c.doGET(ctx, u.String(), token)
}
