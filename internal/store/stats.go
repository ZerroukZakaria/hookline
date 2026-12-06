package store

import (
	"context"
	"fmt"
)

// QueueStats is a point-in-time snapshot of the delivery queue.
type QueueStats struct {
	Pending       int64   // pending deliveries, including scheduled retries and those of paused or disabled endpoints
	Due           int64   // pending deliveries a worker could claim right now
	InFlight      int64   // pending deliveries currently leased to a worker
	OldestDueSecs float64 // how long the oldest claimable delivery has been due; 0 when none
	OpenCircuits  int64   // endpoints currently paused by the circuit breaker
}

// "due" mirrors the predicate of the claim query.
const queueStatsSQL = `
WITH due AS (
    SELECT d.next_attempt_at
      FROM deliveries d
      JOIN endpoints e ON e.id = d.endpoint_id
     WHERE d.state = 'pending'
       AND d.next_attempt_at <= now()
       AND (d.locked_until IS NULL OR d.locked_until < now())
       AND e.enabled
       AND (e.paused_until IS NULL OR e.paused_until <= now())
)
SELECT
    (SELECT count(*) FROM deliveries WHERE state = 'pending'),
    (SELECT count(*) FROM due),
    (SELECT count(*) FROM deliveries WHERE state = 'pending' AND locked_until > now()),
    (SELECT COALESCE(EXTRACT(EPOCH FROM now() - min(next_attempt_at))::float8, 0) FROM due),
    (SELECT count(*) FROM endpoints WHERE paused_until > now())`

// QueueStats reads the queue snapshot. It only touches pending deliveries
// (served by the partial index) and the endpoints table, so it stays cheap on
// large histories.
func (s *Store) QueueStats(ctx context.Context) (QueueStats, error) {
	var q QueueStats
	err := s.Pool.QueryRow(ctx, queueStatsSQL).
		Scan(&q.Pending, &q.Due, &q.InFlight, &q.OldestDueSecs, &q.OpenCircuits)
	if err != nil {
		return QueueStats{}, fmt.Errorf("queue stats: %w", err)
	}
	return q, nil
}
