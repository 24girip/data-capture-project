package stockbit

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"testing"
	"time"

	"stockbit-capture/internal/config"
)

func TestClientFetchBrokerListAndActivity(t *testing.T) {
	var listAuth string
	var actPath, actAuth string
	var actQuery url.Values

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/findata-view/marketdetectors/brokers":
			listAuth = r.Header.Get("Authorization")
			_, _ = w.Write([]byte(`{"message":"ok","data":[{"code":"zp"},{"code":"AK"},{"code":"ak"}]}`))
		case "/findata-view/marketdetectors/activity/AK/detail":
			actPath = r.URL.Path
			actAuth = r.Header.Get("Authorization")
			actQuery = r.URL.Query()
			_, _ = w.Write([]byte(`{"message":"ok","data":{"from":"2026-11-18","to":"2026-11-18","broker_summary":{"brokers_buy":[],"brokers_sell":[]}}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cfg := &config.Config{
		BrokerListURL:         srv.URL + "/findata-view/marketdetectors/brokers",
		BrokerActivityBaseURL: srv.URL + "/findata-view/marketdetectors/activity",
		BroksumTxType:         "TRANSACTION_TYPE_NET",
		BroksumMarketBoard:    "MARKET_BOARD_REGULER",
		BroksumInvestorType:   "INVESTOR_TYPE_ALL",
		HTTPTimeout:           5 * time.Second,
	}
	client := NewClient(cfg, nil)

	codes, err := client.FetchBrokerList(context.Background(), "tok-123")
	if err != nil {
		t.Fatalf("FetchBrokerList error: %v", err)
	}
	if listAuth != "Bearer tok-123" {
		t.Fatalf("listAuth = %q", listAuth)
	}
	wantCodes := []string{"AK", "ZP"}
	if !reflect.DeepEqual(codes, wantCodes) {
		t.Fatalf("codes = %v, want %v", codes, wantCodes)
	}

	raw, err := client.FetchBrokerActivity(context.Background(), "tok-123", "ak", time.Date(2026, 11, 18, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("FetchBrokerActivity error: %v", err)
	}
	if len(raw) == 0 || actPath != "/findata-view/marketdetectors/activity/AK/detail" || actAuth != "Bearer tok-123" {
		t.Fatalf("unexpected activity request: path=%q auth=%q len=%d", actPath, actAuth, len(raw))
	}
	if actQuery.Get("from") != "2026-11-18" || actQuery.Get("to") != "2026-11-18" || actQuery.Get("limit") != "1000" || actQuery.Get("page") != "1" {
		t.Fatalf("unexpected activity query: %v", actQuery)
	}
}

func TestClientFetchBrokerActivityLatestAndDateResolution(t *testing.T) {
	var queries []url.Values
	var paths []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		queries = append(queries, r.URL.Query())
		switch r.URL.Path {
		case "/findata-view/marketdetectors/activity/AK/detail":
			_, _ = w.Write([]byte(`{"message":"ok","data":{"from":"","to":""}}`))
		case "/findata-view/marketdetectors/activity/YP/detail":
			_, _ = w.Write([]byte(`{"message":"ok","data":{"from":"2026-11-30","to":"2026-11-30"}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cfg := &config.Config{
		BrokerActivityBaseURL: srv.URL + "/findata-view/marketdetectors/activity",
		BroksumTxType:         "TRANSACTION_TYPE_NET",
		BroksumMarketBoard:    "MARKET_BOARD_REGULER",
		BroksumInvestorType:   "INVESTOR_TYPE_ALL",
		HTTPTimeout:           5 * time.Second,
	}
	client := NewClient(cfg, nil)

	gotDate, err := client.FetchLatestBroksumDate(context.Background(), "tok-123")
	if err != nil {
		t.Fatalf("FetchLatestBroksumDate error: %v", err)
	}
	if gotDate.Format("2006-01-02") != "2026-11-30" {
		t.Fatalf("gotDate = %s, want 2026-11-30", gotDate.Format("2006-01-02"))
	}
	if len(paths) != 2 || paths[0] != "/findata-view/marketdetectors/activity/AK/detail" || paths[1] != "/findata-view/marketdetectors/activity/YP/detail" {
		t.Fatalf("unexpected paths: %v", paths)
	}
	for i, q := range queries {
		if q.Get("period") != "BROKER_SUMMARY_PERIOD_LATEST" {
			t.Fatalf("query[%d] period = %q, want BROKER_SUMMARY_PERIOD_LATEST", i, q.Get("period"))
		}
		if q.Get("from") != "" || q.Get("to") != "" {
			t.Fatalf("query[%d] unexpected from/to on zero date: %v", i, q)
		}
	}
}
