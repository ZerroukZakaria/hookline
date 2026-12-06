package store_test

import (
	"context"
	"testing"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

func TestQueueStats(t *testing.T) {
	f := newClaimFixture(t)
	ctx := context.Background()
	stats := func(t *testing.T) store.QueueStats {
		t.Helper()
		s, err := f.st.QueueStats(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}

	t.Run("empty queue", func(t *testing.T) {
		f.reset(t)
		if s := stats(t); s != (store.QueueStats{}) {
			t.Errorf("stats = %+v, want all zeros", s)
		}
	})

	t.Run("pending, due and in flight", func(t *testing.T) {
		f.reset(t)
		f.addEvent(t, "k1")
		f.addEvent(t, "k2")
		f.addEvent(t, "k3")
		if s := stats(t); s.Pending != 3 || s.Due != 3 || s.InFlight != 0 {
			t.Fatalf("before claiming: %+v, want 3 pending, 3 due, 0 in flight", s)
		}
		f.claim(t, 1)
		if s := stats(t); s.Pending != 3 || s.Due != 2 || s.InFlight != 1 {
			t.Errorf("after claiming one: %+v, want 3 pending, 2 due, 1 in flight", s)
		}
	})

	t.Run("a scheduled retry is pending but not due", func(t *testing.T) {
		f.reset(t)
		f.addEvent(t, "k1")
		f.exec(t, `UPDATE deliveries SET next_attempt_at = now() + interval '1 hour'`)
		if s := stats(t); s.Pending != 1 || s.Due != 0 || s.OldestDueSecs != 0 {
			t.Errorf("stats = %+v, want 1 pending, none due, age 0", s)
		}
	})

	t.Run("age of the oldest due delivery", func(t *testing.T) {
		f.reset(t)
		f.addEvent(t, "k1")
		f.exec(t, `UPDATE deliveries SET next_attempt_at = now() - interval '90 seconds'`)
		if s := stats(t); s.Due != 1 || s.OldestDueSecs < 90 || s.OldestDueSecs > 120 {
			t.Errorf("stats = %+v, want 1 due delivery about 90s old", s)
		}
	})

	t.Run("a disabled endpoint's deliveries are pending but not due", func(t *testing.T) {
		f.reset(t)
		f.addEvent(t, "k1")
		f.exec(t, `UPDATE endpoints SET enabled = false WHERE id = $1`, f.endpointID)
		if s := stats(t); s.Pending != 1 || s.Due != 0 {
			t.Errorf("stats = %+v, want 1 pending and none due", s)
		}
	})

	t.Run("finished deliveries are not counted", func(t *testing.T) {
		f.reset(t)
		f.addEvent(t, "k1")
		f.exec(t, `UPDATE deliveries SET state = 'delivered', delivered_at = now()`)
		if s := stats(t); s != (store.QueueStats{}) {
			t.Errorf("stats = %+v, want all zeros", s)
		}
	})

	// Keep last: it leaves the endpoint's pause to be cleared explicitly.
	t.Run("an open circuit", func(t *testing.T) {
		f.reset(t)
		f.addEvent(t, "k1")
		f.exec(t, `UPDATE endpoints SET paused_until = now() + interval '1 hour' WHERE id = $1`, f.endpointID)
		s := stats(t)
		f.exec(t, `UPDATE endpoints SET paused_until = NULL WHERE id = $1`, f.endpointID)
		if s.Pending != 1 || s.Due != 0 || s.OpenCircuits != 1 {
			t.Errorf("stats = %+v, want 1 pending, none due, 1 open circuit", s)
		}
	})
}
