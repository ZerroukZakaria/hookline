package api

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestEndpointResponseShowsBreakerState(t *testing.T) {
	mem := newMemEndpoints()
	h := NewHandler(fakeStore{memEndpoints: mem, memEvents: newMemEvents(), memDeliveries: newMemDeliveries()}, Options{})

	created := mustCreate(t, h, keyA, `{"url":"https://example.com/hook"}`)
	if created.ConsecutiveFailures != 0 || created.PausedUntil != nil {
		t.Fatalf("fresh endpoint = %+v", created)
	}

	rec := do(t, h, http.MethodGet, "/v1/endpoints/"+created.ID, keyA, "")
	if body := rec.Body.String(); !strings.Contains(body, `"consecutive_failures":0`) || !strings.Contains(body, `"paused_until":null`) {
		t.Errorf("a healthy endpoint should show zero failures and a null pause: %s", body)
	}

	row := mem.rows[created.ID]
	until := time.Now().Add(time.Minute).UTC().Truncate(time.Second)
	row.ep.ConsecutiveFailures = 5
	row.ep.PausedUntil = &until
	mem.rows[created.ID] = row

	got := decode[endpointResponse](t, do(t, h, http.MethodGet, "/v1/endpoints/"+created.ID, keyA, ""))
	if got.ConsecutiveFailures != 5 || got.PausedUntil == nil || !got.PausedUntil.Equal(until) {
		t.Errorf("get = %+v, want 5 failures paused until %v", got, until)
	}

	list := decode[[]endpointResponse](t, do(t, h, http.MethodGet, "/v1/endpoints", keyA, ""))
	if len(list) != 1 || list[0].ConsecutiveFailures != 5 || list[0].PausedUntil == nil {
		t.Errorf("list = %+v, want the open circuit to show", list)
	}

	rec = do(t, h, http.MethodGet, "/v1/endpoints/"+created.ID, keyA, "")
	if strings.Contains(rec.Body.String(), "secret") {
		t.Errorf("GET leaked a secret field: %s", rec.Body.String())
	}
}
