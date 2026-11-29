package config

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"stockbit-capture/internal/domain"
)

type memAuthStore struct {
	mu      sync.Mutex
	session *domain.AuthSession
}

func (m *memAuthStore) GetSession(_ context.Context, _ string) (*domain.AuthSession, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.session == nil {
		return nil, domain.ErrNotFound
	}
	cp := *m.session
	return &cp, nil
}

func (m *memAuthStore) UpsertSession(_ context.Context, sess domain.AuthSession) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	sess.UpdatedAt = time.Now().UTC()
	m.session = &sess
	return nil
}

func (m *memAuthStore) UpdateStatus(_ context.Context, _, status string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.session == nil {
		return domain.ErrNotFound
	}
	m.session.Status = status
	m.session.UpdatedAt = time.Now().UTC()
	return nil
}

func makeTestJWT(t *testing.T, iat, exp int64) string {
	t.Helper()
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	payloadBytes, err := json.Marshal(map[string]int64{"iat": iat, "exp": exp})
	if err != nil {
		t.Fatal(err)
	}
	payload := base64.RawURLEncoding.EncodeToString(payloadBytes)
	return header + "." + payload + ".sig"
}

func TestParseJWTClaims(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	expExpected := now.Add(2 * time.Hour)
	tok := "Bearer " + makeTestJWT(t, now.Unix(), expExpected.Unix())

	iat, exp, err := ParseJWTClaims(tok)
	if err != nil {
		t.Fatalf("ParseJWTClaims error: %v", err)
	}
	if iat == nil || !iat.Equal(now) {
		t.Fatalf("iat = %v, want %v", iat, now)
	}
	if exp == nil || !exp.Equal(expExpected) {
		t.Fatalf("exp = %v, want %v", exp, expExpected)
	}
}

func TestSetTokenAndStatus(t *testing.T) {
	ctx := context.Background()
	store := &memAuthStore{}
	p := NewDBTokenProvider(store, &Config{})

	now := time.Now().UTC().Truncate(time.Second)
	exp := now.Add(1 * time.Hour)
	jwtStr := makeTestJWT(t, now.Unix(), exp.Unix())

	if err := p.SetToken(ctx, "Bearer "+jwtStr, "ref-1"); err != nil {
		t.Fatalf("SetToken error: %v", err)
	}

	got, err := p.GetToken(ctx)
	if err != nil || got != jwtStr {
		t.Fatalf("GetToken = (%q, %v), want (%q, nil)", got, err, jwtStr)
	}

	st, err := p.Status(ctx)
	if err != nil {
		t.Fatalf("Status error: %v", err)
	}
	if st.Status != domain.AuthStatusActive || !st.HasAccessToken || !st.HasRefreshToken {
		t.Fatalf("unexpected token status: %+v", st)
	}
	if st.ExpiresAt == nil || !st.ExpiresAt.Equal(exp) {
		t.Fatalf("ExpiresAt = %v, want %v", st.ExpiresAt, exp)
	}
}

func TestTryRefreshConcurrentDeduplicationAndExpiredFallback(t *testing.T) {
	ctx := context.Background()
	oldJWT := makeTestJWT(t, 1700000000, 1700003600)
	newJWT := makeTestJWT(t, 1800000000, 1800003600)

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		time.Sleep(50 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]string{
				"access_token":  newJWT,
				"refresh_token": "ref-new",
			},
		})
	}))
	defer srv.Close()

	store := &memAuthStore{}
	p := NewDBTokenProvider(store, &Config{StockbitRefreshURL: srv.URL, HTTPTimeout: 5 * time.Second})
	if err := p.SetToken(ctx, oldJWT, "ref-old"); err != nil {
		t.Fatal(err)
	}

	const workers = 5
	var wg sync.WaitGroup
	wg.Add(workers)
	results := make([]string, workers)
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = p.TryRefresh(ctx)
		}(i)
	}
	wg.Wait()

	if calls.Load() != 1 {
		t.Fatalf("refresh endpoint called %d times, want 1", calls.Load())
	}
	for i := 0; i < workers; i++ {
		if errs[i] != nil || results[i] != newJWT {
			t.Fatalf("worker %d got (%q, %v), want (%q, nil)", i, results[i], errs[i], newJWT)
		}
	}

	// Now verify fallback marks EXPIRED when refresh URL is missing.
	pNoRefresh := NewDBTokenProvider(store, &Config{})
	if _, err := pNoRefresh.TryRefresh(ctx); !errors.Is(err, domain.ErrUnauthorized) {
		t.Fatalf("TryRefresh without refresh URL err = %v, want ErrUnauthorized", err)
	}
	st, err := pNoRefresh.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.Status != domain.AuthStatusExpired {
		t.Fatalf("status = %s, want EXPIRED", st.Status)
	}
}
