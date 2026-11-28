package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// ErrIdempotencyConflict means the idempotency key was already used with a different request body.
var ErrIdempotencyConflict = errors.New("idempotency key reused with a different request")

// Event is a stored event. Payload is only populated by GetEvent.
type Event struct {
	ID        string
	Type      string
	Payload   json.RawMessage
	CreatedAt time.Time
}

type Delivery struct {
	ID            string
	EndpointID    string
	State         string
	AttemptCount  int
	NextAttemptAt time.Time
	LastError     *string
	CreatedAt     time.Time
	DeliveredAt   *time.Time
}

// CreateEvent stores an event and creates one pending delivery per enabled
// endpoint that subscribes to its type, all in a single transaction. If the
// idempotency key was already used with the same payloadHash, it returns the
// original event with created=false. With a different hash it returns
// ErrIdempotencyConflict.
func (s *Store) CreateEvent(ctx context.Context, appID, eventType string, payload json.RawMessage, payloadHash []byte, idempotencyKey string) (ev Event, created bool, err error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return Event{}, false, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx) // no-op after a successful commit

	ev.Type = eventType
	err = tx.QueryRow(ctx,
		`INSERT INTO events (application_id, type, payload, payload_hash, idempotency_key)
		 VALUES ($1, $2, $3, $4, $5)
		 ON CONFLICT (application_id, idempotency_key) DO NOTHING
		 RETURNING id::text, created_at`,
		appID, eventType, payload, payloadHash, idempotencyKey).Scan(&ev.ID, &ev.CreatedAt)

	switch {
	case err == nil:
		_, err = tx.Exec(ctx,
			`INSERT INTO deliveries (event_id, endpoint_id)
			 SELECT $1::uuid, id FROM endpoints
			 WHERE application_id = $2
			   AND enabled
			   AND (cardinality(event_types) = 0 OR $3::text = ANY(event_types))`,
			ev.ID, appID, eventType)
		if err != nil {
			return Event{}, false, fmt.Errorf("fan out deliveries: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return Event{}, false, fmt.Errorf("commit: %w", err)
		}
		return ev, true, nil

	case errors.Is(err, pgx.ErrNoRows):
		// Conflict: the key exists. Look it up and compare request hashes.
		var existingHash []byte
		err = tx.QueryRow(ctx,
			`SELECT id::text, type, payload_hash, created_at
			 FROM events WHERE application_id = $1 AND idempotency_key = $2`,
			appID, idempotencyKey).Scan(&ev.ID, &ev.Type, &existingHash, &ev.CreatedAt)
		if err != nil {
			return Event{}, false, fmt.Errorf("look up existing event: %w", err)
		}
		if !bytes.Equal(existingHash, payloadHash) {
			return Event{}, false, ErrIdempotencyConflict
		}
		return ev, false, nil

	default:
		return Event{}, false, fmt.Errorf("insert event: %w", err)
	}
}

// GetEvent returns an event (with its payload) and its deliveries.
// Events of other applications are reported as ErrNotFound.
func (s *Store) GetEvent(ctx context.Context, appID, id string) (Event, []Delivery, error) {
	var ev Event
	var payload []byte
	err := s.Pool.QueryRow(ctx,
		`SELECT id::text, type, payload, created_at
		 FROM events WHERE id = $1 AND application_id = $2`,
		id, appID).Scan(&ev.ID, &ev.Type, &payload, &ev.CreatedAt)
	if err != nil {
		return Event{}, nil, lookupErr(err, "get event")
	}
	ev.Payload = json.RawMessage(payload)

	rows, err := s.Pool.Query(ctx,
		`SELECT id::text, endpoint_id::text, state, attempt_count, next_attempt_at,
		        last_error, created_at, delivered_at
		 FROM deliveries WHERE event_id = $1 ORDER BY created_at, id`, ev.ID)
	if err != nil {
		return Event{}, nil, fmt.Errorf("list deliveries: %w", err)
	}
	deliveries, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Delivery, error) {
		var d Delivery
		err := r.Scan(&d.ID, &d.EndpointID, &d.State, &d.AttemptCount, &d.NextAttemptAt,
			&d.LastError, &d.CreatedAt, &d.DeliveredAt)
		return d, err
	})
	if err != nil {
		return Event{}, nil, fmt.Errorf("list deliveries: %w", err)
	}
	return ev, deliveries, nil
}
