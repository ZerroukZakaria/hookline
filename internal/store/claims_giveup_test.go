package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

func TestCompleteDeliveryGiveUp(t *testing.T) {
	f := newClaimFixture(t)
	ctx := context.Background()
	status500, status200 := 500, 200

	t.Run("give-up marks the delivery dead and it is never claimed again", func(t *testing.T) {
		f.reset(t)
		id := f.addEvent(t, "k1")
		c := f.claim(t, 1)[0]

		err := f.st.CompleteDelivery(ctx, c, store.AttemptResult{
			GiveUp: true, StartedAt: time.Now(), Duration: time.Millisecond,
			StatusCode: &status500, Error: "HTTP 500 (giving up after 1 attempts)",
		})
		if err != nil {
			t.Fatal(err)
		}

		r := f.row(t, id)
		if r.State != "dead" || r.Locked || r.DeliveredAt || r.Attempts != 1 ||
			r.LastError == nil || *r.LastError != "HTTP 500 (giving up after 1 attempts)" {
			t.Errorf("unexpected delivery state: %+v", r)
		}
		if n := f.attemptCount(t, id); n != 1 {
			t.Errorf("attempts recorded = %d, want 1", n)
		}

		f.exec(t, `UPDATE deliveries SET next_attempt_at = now() - interval '1 second'`)
		if cs := f.claim(t, 10); len(cs) != 0 {
			t.Errorf("claimed %d dead deliveries", len(cs))
		}
	})

	t.Run("a stale worker cannot dead-letter a newer claim", func(t *testing.T) {
		f.reset(t)
		id := f.addEvent(t, "k1")
		a := f.claim(t, 1)[0]
		f.exec(t, `UPDATE deliveries SET locked_until = now() - interval '1 second'`)
		b := f.claim(t, 1)[0]
		if b.Attempt != 2 {
			t.Fatalf("second claim has attempt %d, want 2", b.Attempt)
		}

		err := f.st.CompleteDelivery(ctx, a, store.AttemptResult{
			GiveUp: true, StartedAt: time.Now(), Duration: time.Millisecond,
			StatusCode: &status500, Error: "HTTP 500",
		})
		if !errors.Is(err, store.ErrLeaseLost) {
			t.Fatalf("err = %v, want ErrLeaseLost", err)
		}
		if r := f.row(t, id); r.State != "pending" || r.Attempts != 2 {
			t.Errorf("stale worker changed the delivery: %+v", r)
		}
	})

	t.Run("a delivered result wins over give-up", func(t *testing.T) {
		f.reset(t)
		id := f.addEvent(t, "k1")
		c := f.claim(t, 1)[0]

		err := f.st.CompleteDelivery(ctx, c, store.AttemptResult{
			Delivered: true, GiveUp: true, StartedAt: time.Now(), Duration: time.Millisecond,
			StatusCode: &status200,
		})
		if err != nil {
			t.Fatal(err)
		}
		if r := f.row(t, id); r.State != "delivered" {
			t.Errorf("state = %q, want delivered", r.State)
		}
	})
}
