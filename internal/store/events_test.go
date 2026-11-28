package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

func deliveryEndpointIDs(ds []store.Delivery) []string {
	ids := make([]string, 0, len(ds))
	for _, d := range ds {
		ids = append(ids, d.EndpointID)
	}
	slices.Sort(ids)
	return ids
}

func sortedIDs(ids ...string) []string {
	slices.Sort(ids)
	return ids
}

func TestEvents(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()
	if _, err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	appA, err := st.CreateApplication(ctx, "a", []byte("hash-a"), "hl_aaaaa")
	if err != nil {
		t.Fatal(err)
	}
	appB, err := st.CreateApplication(ctx, "b", []byte("hash-b"), "hl_bbbbb")
	if err != nil {
		t.Fatal(err)
	}

	mustEndpoint := func(app string, types []string) store.Endpoint {
		t.Helper()
		ep, err := st.CreateEndpoint(ctx, app, "https://example.com/hook", "whsec_x", types)
		if err != nil {
			t.Fatal(err)
		}
		return ep
	}
	all := mustEndpoint(appA, nil)
	orders := mustEndpoint(appA, []string{"order.created"})
	_ = mustEndpoint(appA, []string{"invoice.paid"}) // must not receive order events
	disabled := mustEndpoint(appA, nil)
	off := false
	if _, err := st.UpdateEndpoint(ctx, appA, disabled.ID, store.EndpointPatch{Enabled: &off}); err != nil {
		t.Fatal(err)
	}
	_ = mustEndpoint(appB, nil) // another tenant's endpoint must never get our events

	payload := json.RawMessage(`{"order_id": 42}`)
	hash := []byte("hash-1")
	wantEndpoints := sortedIDs(all.ID, orders.ID)

	ev, created, err := st.CreateEvent(ctx, appA, "order.created", payload, hash, "key-1")
	if err != nil || !created {
		t.Fatalf("first create = (created=%v, err=%v)", created, err)
	}

	t.Run("fan-out matches subscriptions", func(t *testing.T) {
		got, deliveries, err := st.GetEvent(ctx, appA, ev.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Type != "order.created" {
			t.Errorf("type = %q", got.Type)
		}
		if ids := deliveryEndpointIDs(deliveries); !slices.Equal(ids, wantEndpoints) {
			t.Errorf("delivery endpoints = %v, want %v", ids, wantEndpoints)
		}
		for _, d := range deliveries {
			if d.State != "pending" || d.AttemptCount != 0 {
				t.Errorf("unexpected initial delivery: %+v", d)
			}
		}
		var p map[string]any
		if err := json.Unmarshal(got.Payload, &p); err != nil || p["order_id"] != float64(42) {
			t.Errorf("payload = %s (err %v)", got.Payload, err)
		}
	})

	t.Run("replay returns the original event without new deliveries", func(t *testing.T) {
		again, created, err := st.CreateEvent(ctx, appA, "order.created", payload, hash, "key-1")
		if err != nil || created || again.ID != ev.ID {
			t.Fatalf("replay = (id=%s created=%v err=%v), want id %s created=false", again.ID, created, err, ev.ID)
		}
		_, deliveries, _ := st.GetEvent(ctx, appA, ev.ID)
		if len(deliveries) != len(wantEndpoints) {
			t.Errorf("deliveries after replay = %d, want %d", len(deliveries), len(wantEndpoints))
		}
	})

	t.Run("same key with a different request is a conflict", func(t *testing.T) {
		_, _, err := st.CreateEvent(ctx, appA, "order.created", payload, []byte("different-hash"), "key-1")
		if !errors.Is(err, store.ErrIdempotencyConflict) {
			t.Errorf("err = %v, want ErrIdempotencyConflict", err)
		}
	})

	t.Run("idempotency keys are per application", func(t *testing.T) {
		other, created, err := st.CreateEvent(ctx, appB, "order.created", payload, hash, "key-1")
		if err != nil || !created || other.ID == ev.ID {
			t.Errorf("other tenant = (id=%s created=%v err=%v)", other.ID, created, err)
		}
	})

	t.Run("get is scoped to the owning application", func(t *testing.T) {
		if _, _, err := st.GetEvent(ctx, appB, ev.ID); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("other tenant: err = %v, want ErrNotFound", err)
		}
		if _, _, err := st.GetEvent(ctx, appA, "not-a-uuid"); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("bad id: err = %v, want ErrNotFound", err)
		}
	})

	t.Run("concurrent identical requests create exactly one event", func(t *testing.T) {
		const n = 20
		type result struct {
			ev      store.Event
			created bool
			err     error
		}
		results := make(chan result, n)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start // release all goroutines at once
				e, c, err := st.CreateEvent(ctx, appA, "order.created", payload, []byte("race-hash"), "race-key")
				results <- result{e, c, err}
			}()
		}
		close(start)
		wg.Wait()
		close(results)

		createdCount := 0
		ids := map[string]bool{}
		for r := range results {
			if r.err != nil {
				t.Errorf("unexpected error: %v", r.err)
				continue
			}
			ids[r.ev.ID] = true
			if r.created {
				createdCount++
			}
		}
		if createdCount != 1 {
			t.Errorf("created = %d times, want exactly 1", createdCount)
		}
		if len(ids) != 1 {
			t.Fatalf("saw %d distinct event ids, want 1", len(ids))
		}
		var id string
		for k := range ids {
			id = k
		}
		_, deliveries, err := st.GetEvent(ctx, appA, id)
		if err != nil {
			t.Fatal(err)
		}
		if len(deliveries) != len(wantEndpoints) {
			t.Errorf("deliveries = %d, want %d (fan-out must not be duplicated)", len(deliveries), len(wantEndpoints))
		}
	})
}
