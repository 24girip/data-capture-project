package stockbit

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"stockbit-capture/internal/config"
	"stockbit-capture/internal/normalizer"
)

func TestClientFetchDoneDetailQueryParams(t *testing.T) {
	var gotPath, gotQuery, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		gotAuth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte(`{"data":{"running_trade":[]}}`))
	}))
	defer srv.Close()

	cfg := &config.Config{
		DoneDetailURL:     srv.URL + "/order-trade/running-trade",
		DoneDetailLimit:   80,
		DoneDetailSort:    "DESC",
		DoneDetailOrderBy: "RUNNING_TRADE_ORDER_BY_TIME",
		HTTPTimeout:       5 * time.Second,
	}
	client := NewClient(cfg, nil)

	dt := time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC)
	_, err := client.FetchDoneDetail(context.Background(), "jwt-abc", DoneDetailRequest{
		Ticker:      "bbca",
		TradeDate:   &dt,
		TradeNumber: "900012345",
	})
	if err != nil {
		t.Fatalf("FetchDoneDetail error: %v", err)
	}
	if gotPath != "/order-trade/running-trade" {
		t.Fatalf("path = %q", gotPath)
	}
	if gotAuth != "Bearer jwt-abc" {
		t.Fatalf("auth = %q", gotAuth)
	}
	wantSubstrs := []string{
		"symbols=BBCA",
		"sort=DESC",
		"limit=80",
		"order_by=RUNNING_TRADE_ORDER_BY_TIME",
		"date=2026-11-27",
		"trade_number=900012345",
	}
	for _, sub := range wantSubstrs {
		if !contains(gotQuery, sub) {
			t.Fatalf("query %q missing %q", gotQuery, sub)
		}
	}

	// Verify limits above Stockbit's 100-row cap are clamped to 100.
	_, err = client.FetchDoneDetail(context.Background(), "jwt-abc", DoneDetailRequest{
		Ticker: "BBCA",
		Limit:  500,
	})
	if err != nil {
		t.Fatalf("FetchDoneDetail(limit=500) error: %v", err)
	}
	if !contains(gotQuery, "limit=100") {
		t.Fatalf("query %q expected clamped limit=100", gotQuery)
	}
}

func TestMockDoneDetailProviderPagination(t *testing.T) {
	mock := NewMockDoneDetailProvider()
	dt := time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC)

	const pageLimit = 80
	var cursor string
	var pageSizes []int
	seen := map[string]struct{}{}

	for {
		raw, err := mock.FetchDoneDetail(context.Background(), "", DoneDetailRequest{
			Ticker:      "BBCA",
			TradeDate:   &dt,
			TradeNumber: cursor,
			Limit:       pageLimit,
		})
		if err != nil {
			t.Fatalf("FetchDoneDetail error: %v", err)
		}
		rows, nextCursor, err := normalizer.NormalizeDoneDetail(raw, normalizer.DoneDetailOptions{FallbackTicker: "BBCA"})
		if err != nil {
			t.Fatalf("NormalizeDoneDetail error: %v", err)
		}
		if len(rows) == 0 {
			break
		}
		pageSizes = append(pageSizes, len(rows))
		for _, r := range rows {
			if _, dup := seen[r.TradeNumber]; dup {
				t.Fatalf("duplicate trade_number across pages: %s", r.TradeNumber)
			}
			seen[r.TradeNumber] = struct{}{}
		}
		cursor = nextCursor
		if len(rows) < pageLimit {
			break
		}
	}

	if len(seen) != 200 || len(pageSizes) != 3 || pageSizes[0] != 80 || pageSizes[1] != 80 || pageSizes[2] != 40 {
		t.Fatalf("expected 200 unique rows in [80 80 40], got %d rows in %v", len(seen), pageSizes)
	}

	// Querying past the final trade_number must return 0 rows.
	rawEnd, err := mock.FetchDoneDetail(context.Background(), "", DoneDetailRequest{
		Ticker:      "BBCA",
		TradeDate:   &dt,
		TradeNumber: cursor,
		Limit:       pageLimit,
	})
	if err != nil {
		t.Fatalf("end query error: %v", err)
	}
	rowsEnd, _, err := normalizer.NormalizeDoneDetail(rawEnd, normalizer.DoneDetailOptions{FallbackTicker: "BBCA"})
	if err != nil || len(rowsEnd) != 0 {
		t.Fatalf("expected 0 rows past end cursor, got %d (err=%v)", len(rowsEnd), err)
	}
}

func contains(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexString(s, sub) >= 0)
}

func indexString(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
