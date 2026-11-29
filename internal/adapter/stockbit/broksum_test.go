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
