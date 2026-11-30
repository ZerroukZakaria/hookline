package store_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

func summaryIDs(ds []store.DeliverySummary) []string {
	ids := make([]string, 0, len(ds))
	for _, d := range ds {
		ids = append(ids, d.ID)
	}
	return ids
}

func TestListAndGetDeliveries(t *testing.T) {
	f := newClaimFixture(t)
	ctx := context.Background()
	other, err := f.st.CreateApplication(ctx, "other", []byte("hash-other"), "hl_other")
	if err != nil {
		t.Fatal(err)
	}
	status200, status500 := 200, 500

	t.Run("list filters by state, limit and tenant, newest first", func(t *testing.T) {
		f.reset(t)
		d1 := f.addEvent(t, "k1")
		d2 := f.addEvent(t, "k2")
		d3 := f.addEvent(t, "k3")
		f.exec(t, `UPDATE deliveries SET created_at = now() - interval '3 minutes', state = 'dead' WHERE id = $1`, d1)
		f.exec(t, `UPDATE deliveries SET created_at = now() - interval '2 minutes' WHERE id = $1`, d2)
		f.exec(t, `UPDATE deliveries SET created_at = now() - interval '1 minute', state = 'delivered', delivered_at = now() WHERE id = $1`, d3)

		all, err := f.st.ListDeliveries(ctx, f.appID, "", 10)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := summaryIDs(all), []string{d3, d2, d1}; !slices.Equal(got, want) {
			t.Fatalf("all = %v, want %v", got, want)
		}
		if all[0].EventType != "order.created" || all[0].EndpointID != f.endpointID || all[0].DeliveredAt == nil {
			t.Errorf("unexpected summary: %+v", all[0])
		}

		dead, err := f.st.ListDeliveries(ctx, f.appID, "dead", 10)
		if err != nil || !slices.Equal(summaryIDs(dead), []string{d1}) {
			t.Errorf("dead = (%v, %v), want [%s]", summaryIDs(dead), err, d1)
		}

		limited, err := f.st.ListDeliveries(ctx, f.appID, "", 2)
		if err != nil || !slices.Equal(summaryIDs(limited), []string{d3, d2}) {
			t.Errorf("limited = (%v, %v), want [%s %s]", summaryIDs(limited), err, d3, d2)
		}

		theirs, err := f.st.ListDeliveries(ctx, other, "", 10)
		if err != nil || len(theirs) != 0 {
			t.Errorf("other tenant sees %d deliveries (err %v), want 0", len(theirs), err)
		}
	})

	t.Run("get returns the delivery with its attempts", func(t *testing.T) {
		f.reset(t)
		id := f.addEvent(t, "k1")

		c1 := f.claim(t, 1)[0]
		if err := f.st.CompleteDelivery(ctx, c1, store.AttemptResult{
			RetryIn: time.Second, StartedAt: time.Now(), Duration: 40 * time.Millisecond,
			StatusCode: &status500, Error: "HTTP 500", Snippet: "boom",
		}); err != nil {
			t.Fatal(err)
		}
		f.exec(t, `UPDATE deliveries SET next_attempt_at = now() - interval '1 second'`)
		c2 := f.claim(t, 1)[0]
		if err := f.st.CompleteDelivery(ctx, c2, store.AttemptResult{
			Delivered: true, StartedAt: time.Now(), Duration: 10 * time.Millisecond, StatusCode: &status200,
		}); err != nil {
			t.Fatal(err)
		}

		sum, attempts, err := f.st.GetDelivery(ctx, f.appID, id)
		if err != nil {
			t.Fatal(err)
		}
		if sum.ID != id || sum.State != "delivered" || sum.AttemptCount != 2 || sum.EventType != "order.created" {
			t.Errorf("summary = %+v", sum)
		}
		if len(attempts) != 2 {
			t.Fatalf("attempts = %d, want 2", len(attempts))
		}
		a1, a2 := attempts[0], attempts[1]
		if a1.Number != 1 || a1.StatusCode == nil || *a1.StatusCode != 500 || a1.Error == nil || *a1.Error != "HTTP 500" ||
			a1.Snippet == nil || *a1.Snippet != "boom" || a1.DurationMS != 40 {
			t.Errorf("attempt 1 = %+v", a1)
		}
		if a2.Number != 2 || a2.StatusCode == nil || *a2.StatusCode != 200 || a2.Error != nil {
			t.Errorf("attempt 2 = %+v", a2)
		}
	})

	t.Run("get is scoped to the owning application", func(t *testing.T) {
		f.reset(t)
		id := f.addEvent(t, "k1")
		if _, _, err := f.st.GetDelivery(ctx, other, id); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("other tenant: err = %v, want ErrNotFound", err)
		}
		for _, bad := range []string{"not-a-uuid", "00000000-0000-0000-0000-000000000000"} {
			if _, _, err := f.st.GetDelivery(ctx, f.appID, bad); !errors.Is(err, store.ErrNotFound) {
				t.Errorf("id %q: err = %v, want ErrNotFound", bad, err)
			}
		}
	})
}

func TestReplayDelivery(t *testing.T) {
	f := newClaimFixture(t)
	ctx := context.Background()
	other, err := f.st.CreateApplication(ctx, "other", []byte("hash-other"), "hl_other")
	if err != nil {
		t.Fatal(err)
	}
	status500, status200 := 500, 200

	t.Run("replay revives a dead delivery with a fresh attempt budget", func(t *testing.T) {
		f.reset(t)
		id := f.addEvent(t, "k1")

		c1 := f.claim(t, 1)[0]
		if err := f.st.CompleteDelivery(ctx, c1, store.AttemptResult{
			GiveUp: true, StartedAt: time.Now(), Duration: time.Millisecond,
			StatusCode: &status500, Error: "HTTP 500 (giving up after 1 attempts)",
		}); err != nil {
			t.Fatal(err)
		}
		if r := f.row(t, id); r.State != "dead" {
			t.Fatalf("state = %q, want dead", r.State)
		}

		sum, err := f.st.ReplayDelivery(ctx, f.appID, id)
		if err != nil {
			t.Fatalf("replay: %v", err)
		}
		if sum.State != "pending" || sum.AttemptCount != 1 || sum.ID != id || sum.EventType != "order.created" {
			t.Errorf("replayed summary = %+v", sum)
		}

		c2 := f.claim(t, 1)
		if len(c2) != 1 {
			t.Fatalf("claimed %d deliveries after replay, want 1", len(c2))
		}
		if c2[0].Attempt != 2 || c2[0].ReplayBase != 1 || c2[0].AttemptsUsed() != 1 {
			t.Errorf("claim = attempt %d, replay base %d, used %d; want 2, 1, 1",
				c2[0].Attempt, c2[0].ReplayBase, c2[0].AttemptsUsed())
		}

		// The new attempt is recorded under the next global number without clashing with attempt 1.
		if err := f.st.CompleteDelivery(ctx, c2[0], store.AttemptResult{
			Delivered: true, StartedAt: time.Now(), Duration: time.Millisecond, StatusCode: &status200,
		}); err != nil {
			t.Fatal(err)
		}
		if n := f.attemptCount(t, id); n != 2 {
			t.Errorf("attempts recorded = %d, want 2", n)
		}

		// A delivered delivery cannot be replayed.
		if _, err := f.st.ReplayDelivery(ctx, f.appID, id); !errors.Is(err, store.ErrNotReplayable) {
			t.Errorf("replay of delivered: err = %v, want ErrNotReplayable", err)
		}
	})

	t.Run("pending deliveries cannot be replayed", func(t *testing.T) {
		f.reset(t)
		id := f.addEvent(t, "k1")
		if _, err := f.st.ReplayDelivery(ctx, f.appID, id); !errors.Is(err, store.ErrNotReplayable) {
			t.Errorf("err = %v, want ErrNotReplayable", err)
		}
	})

	t.Run("replay is scoped to the owning application", func(t *testing.T) {
		f.reset(t)
		id := f.addEvent(t, "k1")
		f.exec(t, `UPDATE deliveries SET state = 'dead', attempt_count = 4 WHERE id = $1`, id)

		if _, err := f.st.ReplayDelivery(ctx, other, id); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("other tenant: err = %v, want ErrNotFound", err)
		}
		if r := f.row(t, id); r.State != "dead" {
			t.Errorf("other tenant changed the delivery: %+v", r)
		}
		for _, bad := range []string{"not-a-uuid", "00000000-0000-0000-0000-000000000000"} {
			if _, err := f.st.ReplayDelivery(ctx, f.appID, bad); !errors.Is(err, store.ErrNotFound) {
				t.Errorf("id %q: err = %v, want ErrNotFound", bad, err)
			}
		}
	})
}
