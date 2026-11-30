package api

import (
	"context"
	"net/http"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

type memDelivery struct {
	appID    string
	sum      store.DeliverySummary
	attempts []store.Attempt
}

// memDeliveries is an in-memory DeliveryStore with the same tenant and replay rules as the real one.
type memDeliveries struct {
	rows      map[string]memDelivery
	lastLimit int
}

func newMemDeliveries() *memDeliveries { return &memDeliveries{rows: map[string]memDelivery{}} }

func (m *memDeliveries) add(appID string, d store.DeliverySummary, attempts ...store.Attempt) {
	m.rows[d.ID] = memDelivery{appID, d, attempts}
}

func (m *memDeliveries) ListDeliveries(_ context.Context, appID, state string, limit int) ([]store.DeliverySummary, error) {
	m.lastLimit = limit
	list := []store.DeliverySummary{}
	for _, r := range m.rows {
		if r.appID == appID && (state == "" || r.sum.State == state) {
			list = append(list, r.sum)
		}
	}
	sort.Slice(list, func(i, j int) bool {
		if !list[i].CreatedAt.Equal(list[j].CreatedAt) {
			return list[i].CreatedAt.After(list[j].CreatedAt)
		}
		return list[i].ID < list[j].ID
	})
	if len(list) > limit {
		list = list[:limit]
	}
	return list, nil
}

func (m *memDeliveries) GetDelivery(_ context.Context, appID, id string) (store.DeliverySummary, []store.Attempt, error) {
	r, ok := m.rows[id]
	if !ok || r.appID != appID {
		return store.DeliverySummary{}, nil, store.ErrNotFound
	}
	return r.sum, r.attempts, nil
}

func (m *memDeliveries) ReplayDelivery(_ context.Context, appID, id string) (store.DeliverySummary, error) {
	r, ok := m.rows[id]
	if !ok || r.appID != appID {
		return store.DeliverySummary{}, store.ErrNotFound
	}
	if r.sum.State != "dead" {
		return store.DeliverySummary{}, store.ErrNotReplayable
	}
	r.sum.State = "pending"
	m.rows[id] = r
	return r.sum, nil
}

func newDeliveryHandler() (http.Handler, *memDeliveries) {
	md := newMemDeliveries()
	t0 := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	mk := func(id, state string, n int, age time.Duration) store.DeliverySummary {
		return store.DeliverySummary{
			ID: id, EventID: "ev-" + id, EventType: "order.created", EndpointID: "ep-1",
			State: state, AttemptCount: n, NextAttemptAt: t0, CreatedAt: t0.Add(age),
		}
	}
	code500, code200 := 500, 200
	errMsg := "HTTP 500"
	md.add("app-1", mk("d-1", "dead", 10, 0))
	md.add("app-1", mk("d-2", "pending", 1, time.Minute))
	md.add("app-1", mk("d-3", "delivered", 2, 2*time.Minute),
		store.Attempt{Number: 1, StartedAt: t0, DurationMS: 40, StatusCode: &code500, Error: &errMsg},
		store.Attempt{Number: 2, StartedAt: t0.Add(time.Second), DurationMS: 10, StatusCode: &code200})
	md.add("app-2", mk("d-4", "dead", 3, 0))

	h := NewHandler(fakeStore{memEndpoints: newMemEndpoints(), memEvents: newMemEvents(), memDeliveries: md}, Options{})
	return h, md
}

func itemIDs(items []deliveryItemResponse) []string {
	ids := make([]string, 0, len(items))
	for _, it := range items {
		ids = append(ids, it.ID)
	}
	return ids
}

func TestListDeliveries(t *testing.T) {
	h, md := newDeliveryHandler()

	t.Run("lists the tenant's deliveries newest first", func(t *testing.T) {
		rec := do(t, h, http.MethodGet, "/v1/deliveries", keyA, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
		}
		items := decode[[]deliveryItemResponse](t, rec)
		if got, want := itemIDs(items), []string{"d-3", "d-2", "d-1"}; !slices.Equal(got, want) {
			t.Errorf("ids = %v, want %v", got, want)
		}
		if items[0].EventType != "order.created" || items[0].AttemptCount != 2 {
			t.Errorf("unexpected item: %+v", items[0])
		}
	})

	t.Run("filters by state", func(t *testing.T) {
		rec := do(t, h, http.MethodGet, "/v1/deliveries?state=dead", keyA, "")
		items := decode[[]deliveryItemResponse](t, rec)
		if !slices.Equal(itemIDs(items), []string{"d-1"}) {
			t.Errorf("ids = %v, want [d-1]", itemIDs(items))
		}
	})

	t.Run("other tenant sees only its own", func(t *testing.T) {
		rec := do(t, h, http.MethodGet, "/v1/deliveries", keyB, "")
		if got := itemIDs(decode[[]deliveryItemResponse](t, rec)); !slices.Equal(got, []string{"d-4"}) {
			t.Errorf("ids = %v, want [d-4]", got)
		}
	})

	t.Run("empty result is an empty array", func(t *testing.T) {
		rec := do(t, h, http.MethodGet, "/v1/deliveries?state=pending", keyB, "")
		if got := strings.TrimSpace(rec.Body.String()); got != "[]" {
			t.Errorf("body = %q, want []", got)
		}
	})

	t.Run("limit handling", func(t *testing.T) {
		do(t, h, http.MethodGet, "/v1/deliveries", keyA, "")
		if md.lastLimit != 50 {
			t.Errorf("default limit = %d, want 50", md.lastLimit)
		}
		do(t, h, http.MethodGet, "/v1/deliveries?limit=1000", keyA, "")
		if md.lastLimit != 200 {
			t.Errorf("clamped limit = %d, want 200", md.lastLimit)
		}
		rec := do(t, h, http.MethodGet, "/v1/deliveries?limit=2", keyA, "")
		if n := len(decode[[]deliveryItemResponse](t, rec)); n != 2 {
			t.Errorf("limit=2 returned %d items", n)
		}
	})

	t.Run("validation", func(t *testing.T) {
		for name, path := range map[string]string{
			"bad state":      "/v1/deliveries?state=bogus",
			"zero limit":     "/v1/deliveries?limit=0",
			"negative limit": "/v1/deliveries?limit=-5",
			"text limit":     "/v1/deliveries?limit=abc",
		} {
			rec := do(t, h, http.MethodGet, path, keyA, "")
			if rec.Code != http.StatusBadRequest || decode[errorBody](t, rec).Error.Code != "validation_error" {
				t.Errorf("%s: status = %d, body %s", name, rec.Code, rec.Body.String())
			}
		}
	})

	t.Run("requires auth", func(t *testing.T) {
		if rec := do(t, h, http.MethodGet, "/v1/deliveries", "", ""); rec.Code != http.StatusUnauthorized {
			t.Errorf("status = %d, want 401", rec.Code)
		}
	})
}

func TestGetDeliveryDetail(t *testing.T) {
	h, _ := newDeliveryHandler()

	rec := do(t, h, http.MethodGet, "/v1/deliveries/d-3", keyA, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	d := decode[deliveryDetailResponse](t, rec)
	if d.ID != "d-3" || d.State != "delivered" || len(d.Attempts) != 2 {
		t.Fatalf("detail = %+v", d)
	}
	a1, a2 := d.Attempts[0], d.Attempts[1]
	if a1.Number != 1 || a1.StatusCode == nil || *a1.StatusCode != 500 || a1.Error == nil || *a1.Error != "HTTP 500" {
		t.Errorf("attempt 1 = %+v", a1)
	}
	if a2.Number != 2 || a2.StatusCode == nil || *a2.StatusCode != 200 || a2.Error != nil {
		t.Errorf("attempt 2 = %+v", a2)
	}

	t.Run("no attempts encodes as an empty array", func(t *testing.T) {
		rec := do(t, h, http.MethodGet, "/v1/deliveries/d-2", keyA, "")
		if !strings.Contains(rec.Body.String(), `"attempts":[]`) {
			t.Errorf("body = %s", rec.Body.String())
		}
	})

	t.Run("other tenant and unknown ids are 404", func(t *testing.T) {
		for _, key := range []string{keyB} {
			if rec := do(t, h, http.MethodGet, "/v1/deliveries/d-3", key, ""); rec.Code != http.StatusNotFound {
				t.Errorf("other tenant = %d, want 404", rec.Code)
			}
		}
		if rec := do(t, h, http.MethodGet, "/v1/deliveries/nope", keyA, ""); rec.Code != http.StatusNotFound {
			t.Errorf("unknown id = %d, want 404", rec.Code)
		}
	})
}

func TestReplayDeliveryHandler(t *testing.T) {
	h, _ := newDeliveryHandler()

	t.Run("replays a dead delivery", func(t *testing.T) {
		rec := do(t, h, http.MethodPost, "/v1/deliveries/d-1/replay", keyA, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
		}
		if got := decode[deliveryItemResponse](t, rec); got.ID != "d-1" || got.State != "pending" {
			t.Errorf("replayed = %+v", got)
		}
	})

	t.Run("replaying again conflicts", func(t *testing.T) {
		rec := do(t, h, http.MethodPost, "/v1/deliveries/d-1/replay", keyA, "")
		if rec.Code != http.StatusConflict || decode[errorBody](t, rec).Error.Code != "not_replayable" {
			t.Errorf("status = %d, body %s", rec.Code, rec.Body.String())
		}
	})

	t.Run("non-dead states conflict", func(t *testing.T) {
		for _, id := range []string{"d-2", "d-3"} {
			if rec := do(t, h, http.MethodPost, "/v1/deliveries/"+id+"/replay", keyA, ""); rec.Code != http.StatusConflict {
				t.Errorf("%s: status = %d, want 409", id, rec.Code)
			}
		}
	})

	t.Run("other tenant, unknown id and missing auth", func(t *testing.T) {
		if rec := do(t, h, http.MethodPost, "/v1/deliveries/d-4/replay", keyA, ""); rec.Code != http.StatusNotFound {
			t.Errorf("other tenant's delivery = %d, want 404", rec.Code)
		}
		if rec := do(t, h, http.MethodPost, "/v1/deliveries/nope/replay", keyA, ""); rec.Code != http.StatusNotFound {
			t.Errorf("unknown id = %d, want 404", rec.Code)
		}
		if rec := do(t, h, http.MethodPost, "/v1/deliveries/d-4/replay", "", ""); rec.Code != http.StatusUnauthorized {
			t.Errorf("no key = %d, want 401", rec.Code)
		}
	})
}
