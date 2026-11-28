package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

type claimFixture struct {
	st         *store.Store
	appID      string
	endpointID string
}

func newClaimFixture(t *testing.T) *claimFixture {
	t.Helper()
	st := newTestStore(t)
	ctx := context.Background()
	if _, err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	appID, err := st.CreateApplication(ctx, "claims", []byte("hash-claims"), "hl_claim")
	if err != nil {
		t.Fatal(err)
	}
	ep, err := st.CreateEndpoint(ctx, appID, "https://example.com/hook", "whsec_claims", nil)
	if err != nil {
		t.Fatal(err)
	}
	return &claimFixture{st: st, appID: appID, endpointID: ep.ID}
}

func (f *claimFixture) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := f.st.Pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

// reset deletes every event (cascading to deliveries and attempts) and re-enables the endpoint.
func (f *claimFixture) reset(t *testing.T) {
	t.Helper()
	f.exec(t, `DELETE FROM events`)
	f.exec(t, `UPDATE endpoints SET enabled = true WHERE id = $1`, f.endpointID)
}

// addEvent creates an event (and so one delivery) and returns the delivery id.
func (f *claimFixture) addEvent(t *testing.T, key string) string {
	t.Helper()
	ctx := context.Background()
	ev, _, err := f.st.CreateEvent(ctx, f.appID, "order.created", json.RawMessage(`{"n": 1}`), []byte(key), key)
	if err != nil {
		t.Fatal(err)
	}
	var id string
	err = f.st.Pool.QueryRow(ctx, `SELECT id::text FROM deliveries WHERE event_id = $1`, ev.ID).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (f *claimFixture) claim(t *testing.T, limit int) []store.Claim {
	t.Helper()
	cs, err := f.st.ClaimDeliveries(context.Background(), limit, 30*time.Second)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	return cs
}

type deliveryRow struct {
	State       string
	Attempts    int
	Locked      bool
	DeliveredAt bool
	LastError   *string
}

func (f *claimFixture) row(t *testing.T, id string) deliveryRow {
	t.Helper()
	var r deliveryRow
	err := f.st.Pool.QueryRow(context.Background(),
		`SELECT state, attempt_count, locked_until IS NOT NULL, delivered_at IS NOT NULL, last_error
		   FROM deliveries WHERE id = $1`, id).
		Scan(&r.State, &r.Attempts, &r.Locked, &r.DeliveredAt, &r.LastError)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func (f *claimFixture) attemptCount(t *testing.T, deliveryID string) int {
	t.Helper()
	var n int
	err := f.st.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM delivery_attempts WHERE delivery_id = $1`, deliveryID).Scan(&n)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestClaimDeliveries(t *testing.T) {
	f := newClaimFixture(t)

	t.Run("claims a due delivery with everything the worker needs", func(t *testing.T) {
		f.reset(t)
		id := f.addEvent(t, "k1")

		cs := f.claim(t, 10)
		if len(cs) != 1 {
			t.Fatalf("claimed %d deliveries, want 1", len(cs))
		}
		c := cs[0]
		if c.DeliveryID != id || c.Attempt != 1 {
			t.Errorf("claim = %+v, want delivery %s attempt 1", c, id)
		}
		if c.URL != "https://example.com/hook" || c.Secret != "whsec_claims" || c.EventType != "order.created" {
			t.Errorf("unexpected endpoint or event data: %+v", c)
		}
		var payload map[string]any
		if err := json.Unmarshal(c.Payload, &payload); err != nil || payload["n"] != float64(1) {
			t.Errorf("payload = %s (err %v)", c.Payload, err)
		}
		if c.EventID == "" || c.EndpointID != f.endpointID || c.EventCreatedAt.IsZero() {
			t.Errorf("missing identifiers: %+v", c)
		}
		if again := f.claim(t, 10); len(again) != 0 {
			t.Errorf("second claim returned %d deliveries while the lease is held", len(again))
		}
	})

	t.Run("an expired lease can be claimed again", func(t *testing.T) {
		f.reset(t)
		id := f.addEvent(t, "k1")
		first := f.claim(t, 1)
		if len(first) != 1 || first[0].Attempt != 1 {
			t.Fatalf("first claim = %+v", first)
		}

		f.exec(t, `UPDATE deliveries SET locked_until = now() - interval '1 second'`)
		second := f.claim(t, 1)
		if len(second) != 1 || second[0].DeliveryID != id || second[0].Attempt != 2 {
			t.Errorf("reclaim = %+v, want delivery %s attempt 2", second, id)
		}
	})

	t.Run("not yet due", func(t *testing.T) {
		f.reset(t)
		f.addEvent(t, "k1")
		f.exec(t, `UPDATE deliveries SET next_attempt_at = now() + interval '1 hour'`)
		if cs := f.claim(t, 10); len(cs) != 0 {
			t.Errorf("claimed %d deliveries that are not due", len(cs))
		}
	})

	t.Run("paused endpoint is skipped and resumes when re-enabled", func(t *testing.T) {
		f.reset(t)
		f.addEvent(t, "k1")
		f.exec(t, `UPDATE endpoints SET enabled = false WHERE id = $1`, f.endpointID)
		if cs := f.claim(t, 10); len(cs) != 0 {
			t.Fatalf("claimed %d deliveries for a disabled endpoint", len(cs))
		}
		f.exec(t, `UPDATE endpoints SET enabled = true WHERE id = $1`, f.endpointID)
		if cs := f.claim(t, 10); len(cs) != 1 {
			t.Errorf("claimed %d deliveries after re-enabling, want 1", len(cs))
		}
	})

	t.Run("finished deliveries are skipped", func(t *testing.T) {
		f.reset(t)
		f.addEvent(t, "k1")
		f.exec(t, `UPDATE deliveries SET state = 'delivered', delivered_at = now()`)
		if cs := f.claim(t, 10); len(cs) != 0 {
			t.Errorf("claimed %d delivered deliveries", len(cs))
		}
		f.exec(t, `UPDATE deliveries SET state = 'dead', delivered_at = NULL`)
		if cs := f.claim(t, 10); len(cs) != 0 {
			t.Errorf("claimed %d dead deliveries", len(cs))
		}
	})

	t.Run("respects the limit and claims the oldest first", func(t *testing.T) {
		f.reset(t)
		d1 := f.addEvent(t, "k1")
		d2 := f.addEvent(t, "k2")
		d3 := f.addEvent(t, "k3")
		for id, ago := range map[string]string{d1: "1 minute", d2: "2 minutes", d3: "3 minutes"} {
			f.exec(t, `UPDATE deliveries SET next_attempt_at = now() - $2::interval WHERE id = $1`, id, ago)
		}

		first := f.claim(t, 2)
		if len(first) != 2 || first[0].DeliveryID != d3 || first[1].DeliveryID != d2 {
			t.Fatalf("first claim = %+v, want [%s %s]", first, d3, d2)
		}
		rest := f.claim(t, 10)
		if len(rest) != 1 || rest[0].DeliveryID != d1 {
			t.Errorf("second claim = %+v, want [%s]", rest, d1)
		}
	})

	t.Run("concurrent claimers never receive the same delivery", func(t *testing.T) {
		f.reset(t)
		const total, workers = 60, 8
		for i := 0; i < total; i++ {
			f.addEvent(t, fmt.Sprintf("race-%d", i))
		}

		var mu sync.Mutex
		seen := map[string]int{}
		errs := make(chan error, workers)
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					cs, err := f.st.ClaimDeliveries(context.Background(), 3, 30*time.Second)
					if err != nil {
						errs <- err
						return
					}
					if len(cs) == 0 {
						return
					}
					mu.Lock()
					for _, c := range cs {
						seen[c.DeliveryID]++
					}
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Errorf("claim failed: %v", err)
		}

		if len(seen) != total {
			t.Errorf("claimed %d distinct deliveries, want %d", len(seen), total)
		}
		for id, n := range seen {
			if n != 1 {
				t.Errorf("delivery %s was claimed %d times, want 1", id, n)
			}
		}
	})
}

func TestCompleteDelivery(t *testing.T) {
	f := newClaimFixture(t)
	ctx := context.Background()
	status200, status500 := 200, 500

	t.Run("success marks the delivery delivered and records the attempt", func(t *testing.T) {
		f.reset(t)
		id := f.addEvent(t, "k1")
		c := f.claim(t, 1)[0]

		err := f.st.CompleteDelivery(ctx, c, store.AttemptResult{
			Delivered: true, StartedAt: time.Now(), Duration: 120 * time.Millisecond,
			StatusCode: &status200, Snippet: "ok",
		})
		if err != nil {
			t.Fatal(err)
		}

		r := f.row(t, id)
		if r.State != "delivered" || !r.DeliveredAt || r.Locked || r.LastError != nil || r.Attempts != 1 {
			t.Errorf("unexpected delivery state: %+v", r)
		}

		var n int
		var sc *int
		var dur int
		var snippet, errMsg *string
		err = f.st.Pool.QueryRow(ctx,
			`SELECT attempt_number, status_code, duration_ms, response_snippet, error
			   FROM delivery_attempts WHERE delivery_id = $1`, id).Scan(&n, &sc, &dur, &snippet, &errMsg)
		if err != nil {
			t.Fatal(err)
		}
		if n != 1 || sc == nil || *sc != 200 || dur != 120 || snippet == nil || *snippet != "ok" || errMsg != nil {
			t.Errorf("attempt = (%d, %v, %d, %v, %v)", n, sc, dur, snippet, errMsg)
		}
	})

	t.Run("failure reschedules the delivery", func(t *testing.T) {
		f.reset(t)
		id := f.addEvent(t, "k1")
		c := f.claim(t, 1)[0]

		err := f.st.CompleteDelivery(ctx, c, store.AttemptResult{
			RetryIn: time.Hour, StartedAt: time.Now(), Duration: time.Second,
			StatusCode: &status500, Error: "HTTP 500",
		})
		if err != nil {
			t.Fatal(err)
		}

		r := f.row(t, id)
		if r.State != "pending" || r.Locked || r.Attempts != 1 || r.LastError == nil || *r.LastError != "HTTP 500" {
			t.Errorf("unexpected delivery state: %+v", r)
		}
		var later bool
		err = f.st.Pool.QueryRow(ctx,
			`SELECT next_attempt_at > now() + interval '59 minutes' FROM deliveries WHERE id = $1`, id).Scan(&later)
		if err != nil || !later {
			t.Errorf("next_attempt_at was not pushed about an hour out (err %v)", err)
		}

		if cs := f.claim(t, 1); len(cs) != 0 {
			t.Fatalf("claimed %d deliveries before the retry time", len(cs))
		}
		f.exec(t, `UPDATE deliveries SET next_attempt_at = now() - interval '1 second'`)
		if cs := f.claim(t, 1); len(cs) != 1 || cs[0].Attempt != 2 {
			t.Errorf("retry claim = %+v, want one claim with attempt 2", cs)
		}
	})

	t.Run("a stale worker cannot overwrite a newer claim", func(t *testing.T) {
		f.reset(t)
		id := f.addEvent(t, "k1")
		a := f.claim(t, 1)[0] // worker A, attempt 1
		f.exec(t, `UPDATE deliveries SET locked_until = now() - interval '1 second'`)
		b := f.claim(t, 1)[0] // worker B, attempt 2
		if b.Attempt != 2 {
			t.Fatalf("second claim has attempt %d, want 2", b.Attempt)
		}

		err := f.st.CompleteDelivery(ctx, a, store.AttemptResult{
			Delivered: true, StartedAt: time.Now(), Duration: time.Millisecond, StatusCode: &status200,
		})
		if !errors.Is(err, store.ErrLeaseLost) {
			t.Fatalf("stale completion err = %v, want ErrLeaseLost", err)
		}
		r := f.row(t, id)
		if r.State != "pending" || r.Attempts != 2 {
			t.Errorf("stale worker changed the delivery: %+v", r)
		}
		if n := f.attemptCount(t, id); n != 1 {
			t.Errorf("attempts recorded = %d, want 1 (the stale attempt really happened)", n)
		}

		if err := f.st.CompleteDelivery(ctx, b, store.AttemptResult{
			Delivered: true, StartedAt: time.Now(), Duration: time.Millisecond, StatusCode: &status200,
		}); err != nil {
			t.Fatalf("current worker completion: %v", err)
		}
		if r := f.row(t, id); r.State != "delivered" {
			t.Errorf("state = %q, want delivered", r.State)
		}
	})

	t.Run("a late worker cannot overwrite a finished delivery", func(t *testing.T) {
		f.reset(t)
		id := f.addEvent(t, "k1")
		a := f.claim(t, 1)[0]
		f.exec(t, `UPDATE deliveries SET locked_until = now() - interval '1 second'`)
		b := f.claim(t, 1)[0]
		if err := f.st.CompleteDelivery(ctx, b, store.AttemptResult{
			Delivered: true, StartedAt: time.Now(), Duration: time.Millisecond, StatusCode: &status200,
		}); err != nil {
			t.Fatal(err)
		}

		err := f.st.CompleteDelivery(ctx, a, store.AttemptResult{
			RetryIn: time.Minute, StartedAt: time.Now(), Duration: time.Millisecond,
			StatusCode: &status500, Error: "HTTP 500",
		})
		if !errors.Is(err, store.ErrLeaseLost) {
			t.Fatalf("late completion err = %v, want ErrLeaseLost", err)
		}
		if r := f.row(t, id); r.State != "delivered" || r.LastError != nil {
			t.Errorf("late worker changed a finished delivery: %+v", r)
		}
		if n := f.attemptCount(t, id); n != 2 {
			t.Errorf("attempts recorded = %d, want 2", n)
		}
	})

	t.Run("a deleted delivery reports a lost lease without erroring", func(t *testing.T) {
		f.reset(t)
		id := f.addEvent(t, "k1")
		c := f.claim(t, 1)[0]
		f.exec(t, `DELETE FROM events`) // cascades to the delivery

		err := f.st.CompleteDelivery(ctx, c, store.AttemptResult{
			Delivered: true, StartedAt: time.Now(), Duration: time.Millisecond, StatusCode: &status200,
		})
		if !errors.Is(err, store.ErrLeaseLost) {
			t.Errorf("err = %v, want ErrLeaseLost", err)
		}
		if n := f.attemptCount(t, id); n != 0 {
			t.Errorf("attempts recorded = %d, want 0", n)
		}
	})

	t.Run("hostile response text is sanitized instead of breaking the insert", func(t *testing.T) {
		f.reset(t)
		id := f.addEvent(t, "k1")
		c := f.claim(t, 1)[0]

		err := f.st.CompleteDelivery(ctx, c, store.AttemptResult{
			RetryIn: time.Minute, StartedAt: time.Now(), Duration: time.Millisecond,
			StatusCode: &status500,
			Error:      "bad\x00error \xff\xfe " + strings.Repeat("x", 5000),
			Snippet:    "\xff\xfe\x00" + strings.Repeat("é", 5000),
		})
		if err != nil {
			t.Fatalf("complete with awkward text: %v", err)
		}

		var snippetBytes, errBytes int
		err = f.st.Pool.QueryRow(ctx,
			`SELECT octet_length(a.response_snippet), octet_length(d.last_error)
			   FROM delivery_attempts a JOIN deliveries d ON d.id = a.delivery_id
			  WHERE a.delivery_id = $1`, id).Scan(&snippetBytes, &errBytes)
		if err != nil {
			t.Fatal(err)
		}
		if snippetBytes == 0 || snippetBytes > 2048 || errBytes == 0 || errBytes > 1000 {
			t.Errorf("stored sizes = (snippet %d, last_error %d), want within limits", snippetBytes, errBytes)
		}
	})
}
