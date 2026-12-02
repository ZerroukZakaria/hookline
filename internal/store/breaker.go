package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// BreakerSettings configures the per-endpoint circuit breaker. A zero
// Threshold (or Pause) disables it.
type BreakerSettings struct {
	Threshold int           // consecutive failed attempts that open the circuit
	Pause     time.Duration // how long an open circuit keeps the endpoint out of the claim queue
}

func (b BreakerSettings) enabled() bool { return b.Threshold > 0 && b.Pause > 0 }

// recordOutcome updates the endpoint's failure counter inside the caller's
// transaction. Every failure at or beyond the threshold (re)opens the circuit,
// so a failed probe after a pause opens it again.
func (b BreakerSettings) recordOutcome(ctx context.Context, tx pgx.Tx, endpointID string, delivered bool) error {
	if !b.enabled() {
		return nil
	}
	if delivered {
		// Write only when there is something to reset: healthy endpoints take no extra writes.
		_, err := tx.Exec(ctx,
			`UPDATE endpoints SET consecutive_failures = 0, paused_until = NULL
			  WHERE id = $1 AND consecutive_failures > 0`, endpointID)
		if err != nil {
			return fmt.Errorf("reset failure count: %w", err)
		}
		return nil
	}
	_, err := tx.Exec(ctx,
		`UPDATE endpoints
		    SET consecutive_failures = consecutive_failures + 1,
		        paused_until = CASE WHEN consecutive_failures + 1 >= $2
		                            THEN now() + make_interval(secs => $3)
		                            ELSE paused_until END
		  WHERE id = $1`,
		endpointID, b.Threshold, b.Pause.Seconds())
	if err != nil {
		return fmt.Errorf("record failure: %w", err)
	}
	return nil
}
