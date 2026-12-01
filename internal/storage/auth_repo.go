package storage

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"stockbit-capture/internal/domain"
)

type AuthRepo struct {
	pool *pgxpool.Pool
}

func NewAuthRepo(pool *pgxpool.Pool) *AuthRepo {
	return &AuthRepo{pool: pool}
}

func (r *AuthRepo) GetSession(ctx context.Context, provider string) (*domain.AuthSession, error) {
	var sess domain.AuthSession
	var refresh pgtype.Text
	var exp pgtype.Timestamptz

	err := r.pool.QueryRow(ctx, `
		SELECT provider, access_token, refresh_token, expires_at, status, updated_at
		FROM etl_auth_sessions
		WHERE provider = $1`, provider).
		Scan(&sess.Provider, &sess.AccessToken, &refresh, &exp, &sess.Status, &sess.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrNotFound
		}
		return nil, fmt.Errorf("get auth session: %w", err)
	}

	if refresh.Valid {
		sess.RefreshToken = refresh.String
	}
	if exp.Valid {
		t := exp.Time
		sess.ExpiresAt = &t
	}
	return &sess, nil
}

func (r *AuthRepo) UpsertSession(ctx context.Context, sess domain.AuthSession) error {
	var refresh pgtype.Text
	if sess.RefreshToken != "" {
		refresh = pgtype.Text{String: sess.RefreshToken, Valid: true}
	}
	var exp pgtype.Timestamptz
	if sess.ExpiresAt != nil {
		exp = pgtype.Timestamptz{Time: *sess.ExpiresAt, Valid: true}
	}

	_, err := r.pool.Exec(ctx, `
		INSERT INTO etl_auth_sessions (provider, access_token, refresh_token, expires_at, status, updated_at)
		VALUES ($1, $2, $3, $4, $5, NOW())
		ON CONFLICT (provider) DO UPDATE SET
			access_token  = EXCLUDED.access_token,
			refresh_token = COALESCE(NULLIF(EXCLUDED.refresh_token, ''), etl_auth_sessions.refresh_token),
			expires_at    = EXCLUDED.expires_at,
			status        = EXCLUDED.status,
			updated_at    = NOW()`,
		sess.Provider, sess.AccessToken, refresh, exp, sess.Status)
	if err != nil {
		return fmt.Errorf("upsert auth session: %w", err)
	}
	return nil
}

func (r *AuthRepo) UpdateStatus(ctx context.Context, provider, status string) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE etl_auth_sessions
		SET status = $2, updated_at = NOW()
		WHERE provider = $1`, provider, status)
	if err != nil {
		return fmt.Errorf("update auth session status: %w", err)
	}
	return nil
}
