package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

var ErrNotFound = errors.New("not found")

// CreateApplication inserts an application and its first API key atomically.
func (s *Store) CreateApplication(ctx context.Context, name string, keyHash []byte, prefix string) (string, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return "", fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx) // no-op if already committed

	var id string
	err = tx.QueryRow(ctx,
		`INSERT INTO applications (name) VALUES ($1) RETURNING id::text`, name).Scan(&id)
	if err != nil {
		return "", fmt.Errorf("insert application: %w", err)
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO api_keys (application_id, key_hash, prefix) VALUES ($1, $2, $3)`,
		id, keyHash, prefix)
	if err != nil {
		return "", fmt.Errorf("insert api key: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return "", fmt.Errorf("commit: %w", err)
	}
	return id, nil
}

// ApplicationIDByKeyHash resolves a non-revoked API key hash to its application.
func (s *Store) ApplicationIDByKeyHash(ctx context.Context, hash []byte) (string, error) {
	var id string
	err := s.Pool.QueryRow(ctx,
		`SELECT application_id::text FROM api_keys WHERE key_hash = $1 AND revoked_at IS NULL`,
		hash).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("lookup api key: %w", err)
	}
	return id, nil
}
