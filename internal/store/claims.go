package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// ErrLeaseLost means the delivery was claimed again (or finished, or deleted)
// since this worker claimed it. The caller must not treat its result as authoritative.
var ErrLeaseLost = errors.New("delivery lease lost")

const (
	maxLastErrorBytes = 1000
	maxSnippetBytes   = 2048
)

// Claim is one delivery leased to a worker, with everything needed to send it.
type Claim struct {
	DeliveryID     string
	Attempt        int // attempt number AND fencing token: it increases on every claim
	ReplayBase     int // attempt count at the last replay; 0 if never replayed
	EventID        string
	EventType      string
	EventCreatedAt time.Time
	Payload        json.RawMessage
	EndpointID     string
	URL            string
	Secret         string
}

// AttemptsUsed is how many attempts this claim is within the current retry
// budget: the attempt number minus the attempts used before the last replay.
func (c Claim) AttemptsUsed() int { return c.Attempt - c.ReplayBase }

// AttemptResult describes how one delivery attempt went.
type AttemptResult struct {
	Delivered  bool
	GiveUp     bool          // when !Delivered: this failure is final, mark the delivery dead
	RetryIn    time.Duration // when !Delivered && !GiveUp: delay before the next attempt
	StartedAt  time.Time
	Duration   time.Duration
	StatusCode *int   // nil when no HTTP response was received
	Error      string // empty on success
	Snippet    string // start of the response body
}

const claimSQL = `
WITH picked AS (
    SELECT d.id
      FROM deliveries d
      JOIN endpoints e ON e.id = d.endpoint_id
     WHERE d.state = 'pending'
       AND d.next_attempt_at <= now()
       AND (d.locked_until IS NULL OR d.locked_until < now())
       AND e.enabled
       AND (e.paused_until IS NULL OR e.paused_until <= now())
     ORDER BY d.next_attempt_at
     LIMIT $1
       FOR UPDATE OF d SKIP LOCKED
), claimed AS (
    UPDATE deliveries d
       SET locked_until  = now() + make_interval(secs => $2),
           attempt_count = d.attempt_count + 1
      FROM picked
     WHERE d.id = picked.id
 RETURNING d.id, d.event_id, d.endpoint_id, d.attempt_count, d.replay_base, d.next_attempt_at
)
SELECT c.id::text, c.attempt_count, c.replay_base, ev.id::text, ev.type, ev.payload, ev.created_at,
       e.id::text, e.url, e.secret
  FROM claimed c
  JOIN events ev ON ev.id = c.event_id
  JOIN endpoints e ON e.id = c.endpoint_id
 ORDER BY c.next_attempt_at, c.id`

// ClaimDeliveries leases up to limit due deliveries to the caller for the lease
// duration. A delivery whose lease has expired (for example because its worker
// crashed) is claimable again. Deliveries of disabled endpoints and of endpoints
// whose circuit is open are skipped. Concurrent callers never receive the same
// delivery.
func (s *Store) ClaimDeliveries(ctx context.Context, limit int, lease time.Duration) ([]Claim, error) {
	if limit <= 0 {
		return nil, nil
	}
	if lease <= 0 {
		return nil, errors.New("lease must be positive")
	}
	rows, err := s.Pool.Query(ctx, claimSQL, limit, lease.Seconds())
	if err != nil {
		return nil, fmt.Errorf("claim deliveries: %w", err)
	}
	claims, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Claim, error) {
		var c Claim
		var payload []byte
		err := r.Scan(&c.DeliveryID, &c.Attempt, &c.ReplayBase, &c.EventID, &c.EventType, &payload,
			&c.EventCreatedAt, &c.EndpointID, &c.URL, &c.Secret)
		c.Payload = json.RawMessage(payload)
		return c, err
	})
	if err != nil {
		return nil, fmt.Errorf("claim deliveries: %w", err)
	}
	return claims, nil
}

const insertAttemptSQL = `
INSERT INTO delivery_attempts
    (delivery_id, attempt_number, started_at, duration_ms, status_code, error, response_snippet)
SELECT $1::uuid, $2::int, $3::timestamptz, $4::int, $5::int, NULLIF($6::text, ''), $7::text
 WHERE EXISTS (SELECT 1 FROM deliveries WHERE id = $1::uuid)`

// CompleteDelivery records the outcome of an attempt. On success the delivery
// becomes 'delivered'. On a final failure (r.GiveUp) it becomes 'dead'. On any
// other failure it stays 'pending' and becomes due again after r.RetryIn. The
// attempt itself is always recorded when the delivery still exists, because
// the HTTP request really happened.
//
// When the result is applied, the endpoint's circuit breaker state is updated
// in the same transaction (lock order: delivery row, then endpoint row).
//
// If another worker has claimed the delivery since (or it already finished),
// the state is left untouched, the breaker is not updated, and ErrLeaseLost
// is returned.
func (s *Store) CompleteDelivery(ctx context.Context, c Claim, r AttemptResult) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx) // no-op after a successful commit

	var tag pgconn.CommandTag
	switch {
	case r.Delivered:
		tag, err = tx.Exec(ctx,
			`UPDATE deliveries
			    SET state = 'delivered', delivered_at = now(), locked_until = NULL, last_error = NULL
			  WHERE id = $1 AND attempt_count = $2 AND state = 'pending'`,
			c.DeliveryID, c.Attempt)
	case r.GiveUp:
		tag, err = tx.Exec(ctx,
			`UPDATE deliveries
			    SET state = 'dead', locked_until = NULL, last_error = NULLIF($3::text, '')
			  WHERE id = $1 AND attempt_count = $2 AND state = 'pending'`,
			c.DeliveryID, c.Attempt, sanitizeText(r.Error, maxLastErrorBytes))
	default:
		tag, err = tx.Exec(ctx,
			`UPDATE deliveries
			    SET locked_until = NULL,
			        next_attempt_at = now() + make_interval(secs => $3),
			        last_error = NULLIF($4::text, '')
			  WHERE id = $1 AND attempt_count = $2 AND state = 'pending'`,
			c.DeliveryID, c.Attempt, r.RetryIn.Seconds(), sanitizeText(r.Error, maxLastErrorBytes))
	}
	if err != nil {
		return fmt.Errorf("update delivery: %w", err)
	}

	_, err = tx.Exec(ctx, insertAttemptSQL,
		c.DeliveryID, c.Attempt, r.StartedAt, r.Duration.Milliseconds(), r.StatusCode,
		sanitizeText(r.Error, maxLastErrorBytes), sanitizeText(r.Snippet, maxSnippetBytes))
	if err != nil {
		return fmt.Errorf("record attempt: %w", err)
	}

	if tag.RowsAffected() > 0 {
		if err := s.Breaker.recordOutcome(ctx, tx, c.EndpointID, r.Delivered); err != nil {
			return fmt.Errorf("update circuit breaker: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

// sanitizeText makes arbitrary remote text safe to store in a Postgres text
// column: invalid UTF-8 is replaced, NUL bytes (which Postgres rejects) are
// removed, and the result is cut to at most max bytes on a character boundary.
func sanitizeText(s string, max int) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	s = strings.ReplaceAll(s, "\x00", "")
	if len(s) > max {
		cut := max
		for cut > 0 && !utf8.RuneStart(s[cut]) {
			cut--
		}
		s = s[:cut]
	}
	return s
}
