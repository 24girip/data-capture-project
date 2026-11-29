package config

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"stockbit-capture/internal/domain"
)

const DefaultAuthProvider = "stockbit"

type TokenProvider interface {
	GetToken(ctx context.Context) (string, error)
	SetToken(ctx context.Context, accessToken, refreshToken string) error
	MarkExpired(ctx context.Context) error
	TryRefresh(ctx context.Context) (string, error)
	Status(ctx context.Context) (*domain.TokenStatus, error)
}

type AuthStore interface {
	GetSession(ctx context.Context, provider string) (*domain.AuthSession, error)
	UpsertSession(ctx context.Context, sess domain.AuthSession) error
	UpdateStatus(ctx context.Context, provider, status string) error
}

type DBTokenProvider struct {
	store            AuthStore
	refreshURL       string
	envAccessToken   string
	envRefreshToken  string
	httpClient       *http.Client
	mu               sync.Mutex
	lastRefreshToken string
	lastRefreshAt    time.Time
}

func NewDBTokenProvider(store AuthStore, cfg *Config) *DBTokenProvider {
	timeout := 15 * time.Second
	var refreshURL, envAccess, envRefresh string
	if cfg != nil {
		if cfg.HTTPTimeout > 0 {
			timeout = cfg.HTTPTimeout
		}
		refreshURL = cfg.StockbitRefreshURL
		envAccess = cfg.StockbitAccessToken
		envRefresh = cfg.StockbitRefreshToken
	}
	return &DBTokenProvider{
		store:           store,
		refreshURL:      refreshURL,
		envAccessToken:  stripBearer(envAccess),
		envRefreshToken: strings.TrimSpace(envRefresh),
		httpClient:      &http.Client{Timeout: timeout},
	}
}

// ParseJWTClaims decodes the payload of a JWT without verifying its signature
// to extract iat and exp timestamps if present.
func ParseJWTClaims(token string) (iat *time.Time, exp *time.Time, err error) {
	raw := stripBearer(token)
	parts := strings.Split(raw, ".")
	if len(parts) < 2 {
		return nil, nil, errors.New("invalid JWT format: expected at least 2 segments")
	}

	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, nil, fmt.Errorf("decode JWT payload: %w", err)
	}

	var claims struct {
		Iat *float64 `json:"iat"`
		Exp *float64 `json:"exp"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return nil, nil, fmt.Errorf("unmarshal JWT claims: %w", err)
	}

	if claims.Iat != nil {
		t := time.Unix(int64(*claims.Iat), 0).UTC()
		iat = &t
	}
	if claims.Exp != nil {
		t := time.Unix(int64(*claims.Exp), 0).UTC()
		exp = &t
	}
	return iat, exp, nil
}

func (p *DBTokenProvider) GetToken(ctx context.Context) (string, error) {
	sess, err := p.store.GetSession(ctx, DefaultAuthProvider)
	if err != nil && !errors.Is(err, domain.ErrNotFound) {
		return "", err
	}

	if sess == nil || errors.Is(err, domain.ErrNotFound) {
		if p.envAccessToken == "" {
			return "", domain.ErrUnauthorized
		}
		if setErr := p.SetToken(ctx, p.envAccessToken, p.envRefreshToken); setErr != nil {
			return "", setErr
		}
		return p.envAccessToken, nil
	}

	if sess.Status == domain.AuthStatusExpired || strings.TrimSpace(sess.AccessToken) == "" {
		return "", domain.ErrUnauthorized
	}
	return stripBearer(sess.AccessToken), nil
}

func (p *DBTokenProvider) SetToken(ctx context.Context, accessToken, refreshToken string) error {
	cleanAccess := stripBearer(accessToken)
	if cleanAccess == "" {
		return errors.New("access token cannot be empty")
	}
	cleanRefresh := strings.TrimSpace(refreshToken)

	_, exp, _ := ParseJWTClaims(cleanAccess)

	p.mu.Lock()
	defer p.mu.Unlock()
	p.lastRefreshToken = ""
	p.lastRefreshAt = time.Time{}

	return p.store.UpsertSession(ctx, domain.AuthSession{
		Provider:     DefaultAuthProvider,
		AccessToken:  cleanAccess,
		RefreshToken: cleanRefresh,
		ExpiresAt:    exp,
		Status:       domain.AuthStatusActive,
	})
}

func (p *DBTokenProvider) MarkExpired(ctx context.Context) error {
	return p.store.UpdateStatus(ctx, DefaultAuthProvider, domain.AuthStatusExpired)
}

// TryRefresh guards token refresh with a mutex so concurrent 401 responses
// execute at most one refresh attempt or immediately mark the session EXPIRED.
func (p *DBTokenProvider) TryRefresh(ctx context.Context) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	sess, err := p.store.GetSession(ctx, DefaultAuthProvider)
	if err != nil && !errors.Is(err, domain.ErrNotFound) {
		return "", err
	}

	if sess != nil && sess.Status == domain.AuthStatusExpired {
		return "", domain.ErrUnauthorized
	}

	// If another worker already refreshed within the last few seconds, reuse it.
	if p.lastRefreshToken != "" && time.Since(p.lastRefreshAt) < 5*time.Second &&
		sess != nil && sess.AccessToken == p.lastRefreshToken && sess.Status == domain.AuthStatusActive {
		return sess.AccessToken, nil
	}

	refreshToken := p.envRefreshToken
	if sess != nil && strings.TrimSpace(sess.RefreshToken) != "" {
		refreshToken = strings.TrimSpace(sess.RefreshToken)
	}

	if p.refreshURL == "" || refreshToken == "" {
		if sess != nil {
			_ = p.store.UpdateStatus(ctx, DefaultAuthProvider, domain.AuthStatusExpired)
		}
		return "", domain.ErrUnauthorized
	}

	newAccess, newRefresh, err := p.callRefreshEndpoint(ctx, refreshToken)
	if err != nil || newAccess == "" {
		if sess != nil {
			_ = p.store.UpdateStatus(ctx, DefaultAuthProvider, domain.AuthStatusExpired)
		}
		return "", domain.ErrUnauthorized
	}
	if newRefresh == "" {
		newRefresh = refreshToken
	}

	_, exp, _ := ParseJWTClaims(newAccess)
	if err := p.store.UpsertSession(ctx, domain.AuthSession{
		Provider:     DefaultAuthProvider,
		AccessToken:  newAccess,
		RefreshToken: newRefresh,
		ExpiresAt:    exp,
		Status:       domain.AuthStatusActive,
	}); err != nil {
		return "", err
	}

	p.lastRefreshToken = newAccess
	p.lastRefreshAt = time.Now()
	return newAccess, nil
}

func (p *DBTokenProvider) Status(ctx context.Context) (*domain.TokenStatus, error) {
	sess, err := p.store.GetSession(ctx, DefaultAuthProvider)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return &domain.TokenStatus{
				Provider: DefaultAuthProvider,
				Status:   domain.AuthStatusExpired,
			}, nil
		}
		return nil, err
	}

	iat, expFromJWT, _ := ParseJWTClaims(sess.AccessToken)
	exp := sess.ExpiresAt
	if exp == nil {
		exp = expFromJWT
	}

	st := &domain.TokenStatus{
		Provider:        sess.Provider,
		Status:          sess.Status,
		HasAccessToken:  strings.TrimSpace(sess.AccessToken) != "",
		HasRefreshToken: strings.TrimSpace(sess.RefreshToken) != "",
		IssuedAt:        iat,
		ExpiresAt:       exp,
		UpdatedAt:       sess.UpdatedAt,
	}

	if exp != nil {
		rem := time.Until(*exp)
		if rem <= 0 {
			st.IsExpired = true
			st.TimeRemaining = "expired"
		} else {
			st.TimeRemaining = rem.Round(time.Second).String()
		}
	}
	if sess.Status == domain.AuthStatusExpired {
		st.IsExpired = true
	}
	return st, nil
}

func (p *DBTokenProvider) callRefreshEndpoint(ctx context.Context, refreshToken string) (string, string, error) {
	bodyBytes, err := json.Marshal(map[string]string{"refresh_token": refreshToken})
	if err != nil {
		return "", "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.refreshURL, bytes.NewReader(bodyBytes))
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", "", fmt.Errorf("refresh returned status %d", resp.StatusCode)
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", "", err
	}

	var parsed struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		Data         struct {
			AccessToken  string `json:"access_token"`
			RefreshToken string `json:"refresh_token"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "", "", err
	}

	access := stripBearer(parsed.AccessToken)
	if access == "" {
		access = stripBearer(parsed.Data.AccessToken)
	}
	refresh := strings.TrimSpace(parsed.RefreshToken)
	if refresh == "" {
		refresh = strings.TrimSpace(parsed.Data.RefreshToken)
	}
	return access, refresh, nil
}

func stripBearer(token string) string {
	t := strings.TrimSpace(token)
	if len(t) >= 7 && strings.EqualFold(t[:7], "Bearer ") {
		return strings.TrimSpace(t[7:])
	}
	return t
}
