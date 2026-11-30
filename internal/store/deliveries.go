package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// ErrNotReplayable means a replay was requested for a delivery that is not dead.
var ErrNotReplayable = errors.New("delivery is not dead")

// DeliverySummary is a delivery as shown to API clients.
type DeliverySummary struct {
	ID            string
	EventID       string
	EventType     string
	EndpointID    string
	State         string
	AttemptCount  int // cumulative attempts, including those before any replay
	NextAttemptAt time.Time
	LastError     *string
	CreatedAt     time.Time
	DeliveredAt   *time.Time
}

// Attempt is one recorded delivery attempt.
type Attempt struct {
	Number     int
	StartedAt  time.Time
	DurationMS int
	StatusCode *int
	Error      *string
	Snippet    *string
}

const summaryCols = `d.id::text, d.event_id::text, ev.type, d.endpoint_id::text, d.state,
	d.attempt_count, d.next_attempt_at, d.last_error, d.created_at, d.delivered_at`

func scanSummary(row pgx.Row) (DeliverySummary, error) {
	var d DeliverySummary
	err := row.Scan(&d.ID, &d.EventID, &d.EventType, &d.EndpointID, &d.State,
		&d.AttemptCount, &d.NextAttemptAt, &d.LastError, &d.CreatedAt, &d.DeliveredAt)
	return d, err
}

// ListDeliveries returns the application's deliveries, newest first. An empty
// state means all states.
func (s *Store) ListDeliveries(ctx context.Context, appID, state string, limit int) ([]DeliverySummary, error) {
	rows, err := s.Pool.Query(ctx,
		`SELECT `+summaryCols+`
		   FROM deliveries d
		   JOIN events ev ON ev.id = d.event_id
		  WHERE ev.application_id = $1 AND ($2::text = '' OR d.state = $2::text)
		  ORDER BY d.created_at DESC, d.id
		  LIMIT $3`,
		appID, state, limit)
	if err != nil {
		return nil, fmt.Errorf("list deliveries: %w", err)
	}
	list, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (DeliverySummary, error) {
		return scanSummary(r)
	})
	if err != nil {
		return nil, fmt.Errorf("list deliveries: %w", err)
	}
	return list, nil
}

// GetDelivery returns one delivery and its attempts, oldest first.
// Deliveries of other applications are reported as ErrNotFound.
func (s *Store) GetDelivery(ctx context.Context, appID, id string) (DeliverySummary, []Attempt, error) {
	sum, err := scanSummary(s.Pool.QueryRow(ctx,
		`SELECT `+summaryCols+`
		   FROM deliveries d
		   JOIN events ev ON ev.id = d.event_id
		  WHERE d.id = $1 AND ev.application_id = $2`,
		id, appID))
	if err != nil {
		return DeliverySummary{}, nil, lookupErr(err, "get delivery")
	}

	rows, err := s.Pool.Query(ctx,
		`SELECT attempt_number, started_at, duration_ms, status_code, error, response_snippet
		   FROM delivery_attempts WHERE delivery_id = $1 ORDER BY attempt_number`, sum.ID)
	if err != nil {
		return DeliverySummary{}, nil, fmt.Errorf("list attempts: %w", err)
	}
	attempts, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Attempt, error) {
		var a Attempt
		err := r.Scan(&a.Number, &a.StartedAt, &a.DurationMS, &a.StatusCode, &a.Error, &a.Snippet)
		return a, err
	})
	if err != nil {
		return DeliverySummary{}, nil, fmt.Errorf("list attempts: %w", err)
	}
	return sum, attempts, nil
}

// ReplayDelivery makes a dead delivery pending again with a fresh retry budget.
// It returns ErrNotFound for unknown deliveries (or other applications') and
// ErrNotReplayable when the delivery is not dead.
func (s *Store) ReplayDelivery(ctx context.Context, appID, id string) (DeliverySummary, error) {
	sum, err := scanSummary(s.Pool.QueryRow(ctx,
		`UPDATE deliveries d
		    SET state = 'pending', replay_base = d.attempt_count,
		        next_attempt_at = now(), locked_until = NULL
		   FROM events ev
		  WHERE d.id = $1 AND ev.id = d.event_id AND ev.application_id = $2 AND d.state = 'dead'
		 RETURNING `+summaryCols,
		id, appID))
	if err == nil {
		return sum, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return DeliverySummary{}, lookupErr(err, "replay delivery")
	}

	// No dead delivery matched: either it does not exist (for this tenant) or it is not dead.
	var one int
	err = s.Pool.QueryRow(ctx,
		`SELECT 1 FROM deliveries d JOIN events ev ON ev.id = d.event_id
		  WHERE d.id = $1 AND ev.application_id = $2`, id, appID).Scan(&one)
	if err != nil {
		return DeliverySummary{}, lookupErr(err, "replay delivery")
	}
	return DeliverySummary{}, ErrNotReplayable
}
