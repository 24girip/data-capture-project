package stockbit

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"stockbit-capture/internal/config"
	"stockbit-capture/internal/domain"
	"stockbit-capture/internal/normalizer"
)

func TestMockOrderBookProviderTicksAndLevels(t *testing.T) {
	mock := NewMockOrderBookProvider()
	tickers := []string{"GOTO", "BUMI", "BMRI", "BBCA", "BBRI"}

	for _, ticker := range tickers {
		raw, err := mock.FetchOrderBook(context.Background(), "", ticker)
		if err != nil {
			t.Fatalf("FetchOrderBook(%s) error: %v", ticker, err)
		}
		snap, err := normalizer.NormalizeOrderBook(raw, ticker, time.Now())
		if err != nil {
			t.Fatalf("NormalizeOrderBook(%s) error: %v", ticker, err)
		}

		var bids, asks []domain.OrderBookLevel
		for _, lv := range snap.Levels {
			if lv.Side == domain.SideBid {
				bids = append(bids, lv)
			} else if lv.Side == domain.SideAsk {
				asks = append(asks, lv)
			}
		}
		if len(bids) != 10 || len(asks) != 10 {
			t.Fatalf("%s levels = (%d bids, %d asks), want (10, 10)", ticker, len(bids), len(asks))
		}
		if bids[0].Price.GreaterThanOrEqual(asks[0].Price) {
			t.Fatalf("%s crossed book: best bid %s >= best ask %s", ticker, bids[0].Price, asks[0].Price)
		}

		for i := 1; i < len(bids); i++ {
			hi := bids[i-1].Price.IntPart()
			lo := bids[i].Price.IntPart()
			wantDiff := IDXTickSize(lo)
			if hi-lo != wantDiff {
				t.Fatalf("%s bid step %d->%d diff=%d, want tick %d", ticker, hi, lo, hi-lo, wantDiff)
			}
		}
		for i := 1; i < len(asks); i++ {
			lo := asks[i-1].Price.IntPart()
			hi := asks[i].Price.IntPart()
			wantDiff := IDXTickSize(lo)
			if hi-lo != wantDiff {
				t.Fatalf("%s ask step %d->%d diff=%d, want tick %d", ticker, lo, hi, hi-lo, wantDiff)
			}
		}
	}
}

func TestClientFetchOrderBookLiveTemplate(t *testing.T) {
	var seenPath, seenAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenPath = r.URL.Path
		seenAuth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte(`{"data":{"symbol":"BBCA","lastprice":"10150","previous":"10100","bid":[],"offer":[]}}`))
	}))
	defer srv.Close()

	cfg := &config.Config{
		OrderBookURLTemplate: srv.URL + "/company-price-feed/v2/orderbook/companies/{TICKER}",
		HTTPTimeout:          5 * time.Second,
	}
	client := NewClient(cfg, nil)
	raw, err := client.FetchOrderBook(context.Background(), "my-jwt", "bbca")
	if err != nil {
		t.Fatalf("FetchOrderBook error: %v", err)
	}
	if seenPath != "/company-price-feed/v2/orderbook/companies/BBCA" {
		t.Fatalf("path = %q", seenPath)
	}
	if seenAuth != "Bearer my-jwt" {
		t.Fatalf("auth header = %q", seenAuth)
	}
	if len(raw) == 0 {
		t.Fatal("empty response")
	}
}
