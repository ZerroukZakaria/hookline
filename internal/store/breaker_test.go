package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

type breakerState struct {
	Failures       int
	HasPausedUntil bool
	Paused         bool // paused_until is in the future
}

func endpointBreaker(t *testing.T, f *claimFixture) breakerState {
	t.Helper()
	var s breakerState
	err := f.st.Pool.QueryRow(context.Background(),
		`SELECT consecutive_failures, paused_until IS NOT NULL, COALESCE(paused_until > now(), false)
		   FROM endpoints WHERE id = $1`, f.endpointID).Scan(&s.Failures, &s.HasPausedUntil, &s.Paused)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func endpointXmin(t *testing.T, f *claimFixture) string {
	t.Helper()
	var x string
	if err := f.st.Pool.QueryRow(context.Background(),
		`SELECT xmin::text FROM endpoints WHERE id = $1`, f.endpointID).Scan(&x); err != nil {
		t.Fatal(err)
	}
	return x
}

// resetBreaker clears events and the endpoint's breaker state and installs settings.
func resetBreaker(t *testing.T, f *claimFixture, settings store.BreakerSettings) {
	t.Helper()
	f.reset(t)
	f.exec(t, `UPDATE endpoints SET consecutive_failures = 0, paused_until = NULL WHERE id = $1`, f.endpointID)
	f.st.Breaker = settings
}

func expirePause(t *testing.T, f *claimFixture) {
	t.Helper()
	f.exec(t, `UPDATE endpoints SET paused_until = now() - interval '1 second' WHERE id = $1`, f.endpointID)
}

// failedResult is a failure that is due again immediately.
func failedResult() store.AttemptResult {
	code := 500
	return store.AttemptResult{StartedAt: time.Now(), Duration: time.Millisecond, StatusCode: &code, Error: "HTTP 500"}
}

func deliveredResult() store.AttemptResult {
	code := 200
	return store.AttemptResult{Delivered: true, StartedAt: time.Now(), Duration: time.Millisecond, StatusCode: &code}
}

// claimAndComplete claims one due delivery and completes it with r.
func claimAndComplete(t *testing.T, f *claimFixture, r store.AttemptResult) {
	t.Helper()
	cs := f.claim(t, 1)
	if len(cs) != 1 {
		t.Fatalf("claimed %d deliveries, want 1", len(cs))
	}
	if err := f.st.CompleteDelivery(context.Background(), cs[0], r); err != nil {
		t.Fatalf("complete: %v", err)
	}
}

func TestCircuitBreaker(t *testing.T) {
	f := newClaimFixture(t)
	ctx := context.Background()
	on := store.BreakerSettings{Threshold: 3, Pause: time.Minute}

	t.Run("opens at the threshold and keeps the endpoint out of the claim queue", func(t *testing.T) {
		resetBreaker(t, f, on)
		id := f.addEvent(t, "k1")

		for i := 1; i <= 2; i++ {
			claimAndComplete(t, f, failedResult())
			if s := endpointBreaker(t, f); s.Failures != i || s.HasPausedUntil {
				t.Fatalf("after %d failures: %+v, want %d failures and no pause", i, s, i)
			}
		}
		claimAndComplete(t, f, failedResult())
		if s := endpointBreaker(t, f); s.Failures != 3 || !s.Paused {
			t.Fatalf("after 3 failures: %+v, want 3 failures and an open circuit", s)
		}

		// The delivery is due (retry delay 0) but must not be claimed while the circuit is open.
		if cs := f.claim(t, 10); len(cs) != 0 {
			t.Errorf("claimed %d deliveries from a paused endpoint", len(cs))
		}
		if r := f.row(t, id); r.Attempts != 3 || r.State != "pending" {
			t.Errorf("delivery = %+v, want pending with 3 attempts (a paused endpoint burns no attempts)", r)
		}
	})

	t.Run("after the pause a failed probe re-opens the circuit and a successful one closes it", func(t *testing.T) {
		resetBreaker(t, f, on)
		f.addEvent(t, "k1")
		for i := 0; i < 3; i++ {
			claimAndComplete(t, f, failedResult())
		}

		expirePause(t, f)
		if s := endpointBreaker(t, f); s.Paused || s.Failures != 3 {
			t.Fatalf("after the pause expired: %+v", s)
		}

		claimAndComplete(t, f, failedResult()) // the probe fails
		if s := endpointBreaker(t, f); s.Failures != 4 || !s.Paused {
			t.Fatalf("after a failed probe: %+v, want 4 failures and the circuit open again", s)
		}
		if cs := f.claim(t, 1); len(cs) != 0 {
			t.Fatalf("claimed %d deliveries right after the circuit re-opened", len(cs))
		}

		expirePause(t, f)
		claimAndComplete(t, f, deliveredResult()) // the probe succeeds
		if s := endpointBreaker(t, f); s.Failures != 0 || s.HasPausedUntil {
			t.Errorf("after a successful probe: %+v, want a closed circuit", s)
		}
	})

	t.Run("a success resets the failure count", func(t *testing.T) {
		resetBreaker(t, f, on)
		f.addEvent(t, "k1")
		claimAndComplete(t, f, failedResult())
		claimAndComplete(t, f, failedResult())
		if s := endpointBreaker(t, f); s.Failures != 2 {
			t.Fatalf("after 2 failures: %+v", s)
		}
		claimAndComplete(t, f, deliveredResult())
		if s := endpointBreaker(t, f); s.Failures != 0 || s.HasPausedUntil {
			t.Errorf("after a success: %+v, want 0 failures", s)
		}
	})

	t.Run("a success on a healthy endpoint does not write to the endpoint row", func(t *testing.T) {
		resetBreaker(t, f, on)
		f.addEvent(t, "k1")
		before := endpointXmin(t, f)
		claimAndComplete(t, f, deliveredResult())
		if after := endpointXmin(t, f); after != before {
			t.Errorf("endpoint row was rewritten (xmin %s -> %s)", before, after)
		}
	})

	t.Run("a failure from a worker that lost its lease does not count", func(t *testing.T) {
		resetBreaker(t, f, on)
		f.addEvent(t, "k1")
		a := f.claim(t, 1)[0]
		f.exec(t, `UPDATE deliveries SET locked_until = now() - interval '1 second'`)
		b := f.claim(t, 1)[0]

		if err := f.st.CompleteDelivery(ctx, a, failedResult()); !errors.Is(err, store.ErrLeaseLost) {
			t.Fatalf("err = %v, want ErrLeaseLost", err)
		}
		if s := endpointBreaker(t, f); s.Failures != 0 {
			t.Errorf("the stale failure was counted: %+v", s)
		}
		if err := f.st.CompleteDelivery(ctx, b, failedResult()); err != nil {
			t.Fatal(err)
		}
		if s := endpointBreaker(t, f); s.Failures != 1 {
			t.Errorf("the current worker's failure was not counted: %+v", s)
		}
	})

	t.Run("a zero threshold disables the breaker", func(t *testing.T) {
		resetBreaker(t, f, store.BreakerSettings{})
		f.addEvent(t, "k1")
		for i := 0; i < 5; i++ {
			claimAndComplete(t, f, failedResult())
		}
		if s := endpointBreaker(t, f); s.Failures != 0 || s.HasPausedUntil {
			t.Errorf("breaker state changed while disabled: %+v", s)
		}
		if cs := f.claim(t, 1); len(cs) != 1 {
			t.Errorf("claimed %d deliveries, want 1 (nothing is paused)", len(cs))
		}
	})

	// Keep this subtest last: it adds a second endpoint (removed again on cleanup).
	t.Run("a paused endpoint does not block other endpoints", func(t *testing.T) {
		resetBreaker(t, f, on)
		first := f.addEvent(t, "k1")

		other, err := f.st.CreateEndpoint(ctx, f.appID, "https://other.example.com/hook", "whsec_other", nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.exec(t, `DELETE FROM endpoints WHERE id = $1`, other.ID) })

		var otherDelivery string
		err = f.st.Pool.QueryRow(ctx,
			`INSERT INTO deliveries (event_id, endpoint_id)
			 SELECT event_id, $2::uuid FROM deliveries WHERE id = $1::uuid
			 RETURNING id::text`, first, other.ID).Scan(&otherDelivery)
		if err != nil {
			t.Fatal(err)
		}
		f.exec(t, `UPDATE endpoints SET paused_until = now() + interval '1 hour' WHERE id = $1`, f.endpointID)

		cs := f.claim(t, 10)
		if len(cs) != 1 || cs[0].DeliveryID != otherDelivery {
			t.Fatalf("claims = %+v, want only the delivery %s of the healthy endpoint", cs, otherDelivery)
		}
	})
}
