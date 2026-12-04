package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type Endpoint struct {
	ID                  string
	URL                 string
	Secret              string
	EventTypes          []string
	Enabled             bool
	CreatedAt           time.Time
	ConsecutiveFailures int        // consecutive failed delivery attempts (circuit breaker)
	PausedUntil         *time.Time // set only while the circuit is open
}

// EndpointPatch holds optional changes. A nil field means "leave unchanged".
// For EventTypes, nil means unchanged while an empty non-nil slice means
// "subscribe to all events".
type EndpointPatch struct {
	URL        *string
	EventTypes []string
	Enabled    *bool
}

// paused_until is reported only while it lies in the future.
const endpointCols = `id::text, url, secret, event_types, enabled, created_at,
	consecutive_failures, CASE WHEN paused_until > now() THEN paused_until END`

const maxListEndpoints = 100

func scanEndpoint(row pgx.Row) (Endpoint, error) {
	var e Endpoint
	err := row.Scan(&e.ID, &e.URL, &e.Secret, &e.EventTypes, &e.Enabled, &e.CreatedAt,
		&e.ConsecutiveFailures, &e.PausedUntil)
	return e, err
}

// lookupErr turns "no such row" and "that is not a valid UUID" into
// ErrNotFound, so a garbage id in a URL becomes a 404 rather than a 500.
func lookupErr(err error, what string) error {
	var pgErr *pgconn.PgError
	if errors.Is(err, pgx.ErrNoRows) || (errors.As(err, &pgErr) && pgErr.Code == "22P02") {
		return ErrNotFound
	}
	return fmt.Errorf("%s: %w", what, err)
}

func (s *Store) CreateEndpoint(ctx context.Context, appID, url, secret string, eventTypes []string) (Endpoint, error) {
	if eventTypes == nil {
		eventTypes = []string{} // a nil slice would be sent as NULL and violate NOT NULL
	}
	e, err := scanEndpoint(s.Pool.QueryRow(ctx,
		`INSERT INTO endpoints (application_id, url, secret, event_types)
		 VALUES ($1, $2, $3, $4) RETURNING `+endpointCols,
		appID, url, secret, eventTypes))
	if err != nil {
		return Endpoint{}, fmt.Errorf("insert endpoint: %w", err)
	}
	return e, nil
}

func (s *Store) ListEndpoints(ctx context.Context, appID string) ([]Endpoint, error) {
	rows, err := s.Pool.Query(ctx,
		`SELECT `+endpointCols+` FROM endpoints
		 WHERE application_id = $1 ORDER BY created_at DESC, id LIMIT $2`,
		appID, maxListEndpoints)
	if err != nil {
		return nil, fmt.Errorf("list endpoints: %w", err)
	}
	list, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Endpoint, error) {
		return scanEndpoint(r)
	})
	if err != nil {
		return nil, fmt.Errorf("list endpoints: %w", err)
	}
	return list, nil
}

func (s *Store) GetEndpoint(ctx context.Context, appID, id string) (Endpoint, error) {
	e, err := scanEndpoint(s.Pool.QueryRow(ctx,
		`SELECT `+endpointCols+` FROM endpoints WHERE id = $1 AND application_id = $2`,
		id, appID))
	if err != nil {
		return Endpoint{}, lookupErr(err, "get endpoint")
	}
	return e, nil
}

func (s *Store) UpdateEndpoint(ctx context.Context, appID, id string, p EndpointPatch) (Endpoint, error) {
	e, err := scanEndpoint(s.Pool.QueryRow(ctx,
		`UPDATE endpoints SET
		     url         = COALESCE($3, url),
		     event_types = COALESCE($4, event_types),
		     enabled     = COALESCE($5, enabled)
		 WHERE id = $1 AND application_id = $2
		 RETURNING `+endpointCols,
		id, appID, p.URL, p.EventTypes, p.Enabled))
	if err != nil {
		return Endpoint{}, lookupErr(err, "update endpoint")
	}
	return e, nil
}

func (s *Store) DeleteEndpoint(ctx context.Context, appID, id string) error {
	tag, err := s.Pool.Exec(ctx,
		`DELETE FROM endpoints WHERE id = $1 AND application_id = $2`, id, appID)
	if err != nil {
		return lookupErr(err, "delete endpoint")
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}
