package store_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

func TestEndpoints(t *testing.T) {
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

	created, err := st.CreateEndpoint(ctx, appA, "https://example.com/hook", "whsec_x", nil)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if created.EventTypes == nil || len(created.EventTypes) != 0 || !created.Enabled {
		t.Fatalf("unexpected defaults: %+v", created)
	}

	t.Run("get is scoped to the owning application", func(t *testing.T) {
		got, err := st.GetEndpoint(ctx, appA, created.ID)
		if err != nil || got.Secret != "whsec_x" {
			t.Fatalf("get = (%+v, %v)", got, err)
		}
		if _, err := st.GetEndpoint(ctx, appB, created.ID); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("other tenant: err = %v, want ErrNotFound", err)
		}
	})

	t.Run("invalid id is not found", func(t *testing.T) {
		if _, err := st.GetEndpoint(ctx, appA, "not-a-uuid"); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("err = %v, want ErrNotFound", err)
		}
	})

	t.Run("list returns only own endpoints", func(t *testing.T) {
		a, err := st.ListEndpoints(ctx, appA)
		if err != nil || len(a) != 1 {
			t.Fatalf("list A = (%d, %v)", len(a), err)
		}
		b, err := st.ListEndpoints(ctx, appB)
		if err != nil || b == nil || len(b) != 0 {
			t.Fatalf("list B = (%v, %v), want empty non-nil slice", b, err)
		}
	})

	t.Run("patch changes only the given fields", func(t *testing.T) {
		off := false
		upd, err := st.UpdateEndpoint(ctx, appA, created.ID,
			store.EndpointPatch{Enabled: &off, EventTypes: []string{"order.created"}})
		if err != nil {
			t.Fatal(err)
		}
		if upd.Enabled || upd.URL != created.URL || !slices.Equal(upd.EventTypes, []string{"order.created"}) {
			t.Errorf("unexpected result: %+v", upd)
		}

		upd, err = st.UpdateEndpoint(ctx, appA, created.ID, store.EndpointPatch{EventTypes: []string{}})
		if err != nil || len(upd.EventTypes) != 0 {
			t.Errorf("empty event types should clear the filter, got (%+v, %v)", upd, err)
		}

		if _, err := st.UpdateEndpoint(ctx, appB, created.ID, store.EndpointPatch{Enabled: &off}); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("other tenant update: err = %v, want ErrNotFound", err)
		}
	})

	t.Run("delete is scoped and final", func(t *testing.T) {
		if err := st.DeleteEndpoint(ctx, appB, created.ID); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("other tenant delete: err = %v, want ErrNotFound", err)
		}
		if err := st.DeleteEndpoint(ctx, appA, created.ID); err != nil {
			t.Fatalf("delete: %v", err)
		}
		if _, err := st.GetEndpoint(ctx, appA, created.ID); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("after delete: err = %v, want ErrNotFound", err)
		}
	})
}
