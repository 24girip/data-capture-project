package stockbit

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"stockbit-capture/internal/config"
	"stockbit-capture/internal/domain"
)

func TestClientFetchTradeBookQueryParams(t *testing.T) {
	var gotPath, gotQuery, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		gotAuth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte(`{"data":{"date":"2026-11-30","book":[]}}`))
	}))
	defer srv.Close()

	cfg := &config.Config{
		TradeBookURL: srv.URL + "/order-trade/trade-book",
		HTTPTimeout:  5 * time.Second,
	}
	client := NewClient(cfg, nil)

	dt := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	if _, err := client.FetchTradeBook(context.Background(), "jwt-tb", domain.CaptureJob{
		Ticker:    "bumi",
		TradeDate: dt,
	}); err != nil {
		t.Fatalf("FetchTradeBook with date error: %v", err)
	}
	if gotPath != "/order-trade/trade-book" || gotAuth != "Bearer jwt-tb" {
		t.Fatalf("unexpected path/auth: %q / %q", gotPath, gotAuth)
	}
	for _, want := range []string{
		"symbol=BUMI",
		"group_by=GROUP_BY_PRICE",
		"time_interval=10m",
		"mode=TRADE_BOOK_MODE_OVERALL",
		"date=2026-11-30",
	} {
		if !contains(gotQuery, want) {
			t.Fatalf("query %q missing %q", gotQuery, want)
		}
	}

	if _, err := client.FetchTradeBook(context.Background(), "jwt-tb", domain.CaptureJob{
		Ticker:          "BBCA",
		TradeDate:       dt,
		UseLatestPeriod: true,
	}); err != nil {
		t.Fatalf("FetchTradeBook latest error: %v", err)
	}
	if contains(gotQuery, "date=") {
		t.Fatalf("UseLatestPeriod query %q should omit date param", gotQuery)
	}
}
