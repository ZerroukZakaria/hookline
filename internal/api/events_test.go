package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

// memEvents is an in-memory EventStore with the same idempotency and tenant rules as the real one.
type memEvents struct {
	n     int
	byKey map[string]memEvent
	byID  map[string]memEvent
}

type memEvent struct {
	appID string
	ev    store.Event // includes Payload
	hash  []byte
}

func newMemEvents() *memEvents {
	return &memEvents{byKey: map[string]memEvent{}, byID: map[string]memEvent{}}
}

func (m *memEvents) CreateEvent(_ context.Context, appID, typ string, payload json.RawMessage, hash []byte, key string) (store.Event, bool, error) {
	k := appID + "\x00" + key
	if r, ok := m.byKey[k]; ok {
		if !bytes.Equal(r.hash, hash) {
			return store.Event{}, false, store.ErrIdempotencyConflict
		}
		ev := r.ev
		ev.Payload = nil
		return ev, false, nil
	}
	m.n++
	full := store.Event{ID: fmt.Sprintf("ev-%d", m.n), Type: typ, Payload: payload, CreatedAt: time.Now().UTC()}
	rec := memEvent{appID, full, hash}
	m.byKey[k] = rec
	m.byID[full.ID] = rec
	out := full
	out.Payload = nil
	return out, true, nil
}

func (m *memEvents) GetEvent(_ context.Context, appID, id string) (store.Event, []store.Delivery, error) {
	r, ok := m.byID[id]
	if !ok || r.appID != appID {
		return store.Event{}, nil, store.ErrNotFound
	}
	d := store.Delivery{
		ID: "d-1", EndpointID: "ep-1", State: "pending",
		NextAttemptAt: r.ev.CreatedAt, CreatedAt: r.ev.CreatedAt,
	}
	return r.ev, []store.Delivery{d}, nil
}

func postEvent(t *testing.T, h http.Handler, apiKey, idemKey, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/events", strings.NewReader(body))
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

const orderBody = `{"type":"order.created","payload":{"order_id":42}}`

func TestCreateEvent(t *testing.T) {
	h := newTestHandler(Options{})

	rec := postEvent(t, h, keyA, "key-1", orderBody)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Location"); got != "/v1/events/ev-1" {
		t.Errorf("Location = %q", got)
	}
	if rec.Header().Get("Idempotent-Replayed") != "" {
		t.Error("a new event must not be marked as a replay")
	}
	ev := decode[eventResponse](t, rec)
	if ev.ID != "ev-1" || ev.Type != "order.created" {
		t.Errorf("unexpected body: %+v", ev)
	}
	if strings.Contains(rec.Body.String(), "payload") {
		t.Errorf("response should not echo the payload: %s", rec.Body.String())
	}
}

func TestEventIdempotency(t *testing.T) {
	h := newTestHandler(Options{})
	first := decode[eventResponse](t, postEvent(t, h, keyA, "key-1", orderBody))

	t.Run("same key and same body is a replay", func(t *testing.T) {
		rec := postEvent(t, h, keyA, "key-1", orderBody)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if rec.Header().Get("Idempotent-Replayed") != "true" {
			t.Error("missing Idempotent-Replayed header")
		}
		if got := decode[eventResponse](t, rec); got.ID != first.ID {
			t.Errorf("replay returned event %s, want %s", got.ID, first.ID)
		}
	})

	t.Run("same key and different payload is a conflict", func(t *testing.T) {
		rec := postEvent(t, h, keyA, "key-1", `{"type":"order.created","payload":{"order_id":43}}`)
		if rec.Code != http.StatusUnprocessableEntity {
			t.Fatalf("status = %d, want 422", rec.Code)
		}
		if got := decode[errorBody](t, rec).Error.Code; got != "idempotency_conflict" {
			t.Errorf("code = %q", got)
		}
	})

	t.Run("same JSON with different whitespace is also a conflict", func(t *testing.T) {
		// Documented behavior: the fingerprint is the raw body, not canonical JSON.
		rec := postEvent(t, h, keyA, "key-1", `{"type": "order.created", "payload": {"order_id": 42}}`)
		if rec.Code != http.StatusUnprocessableEntity {
			t.Errorf("status = %d, want 422", rec.Code)
		}
	})

	t.Run("keys are per tenant", func(t *testing.T) {
		rec := postEvent(t, h, keyB, "key-1", orderBody)
		if rec.Code != http.StatusCreated {
			t.Errorf("other tenant status = %d, want 201", rec.Code)
		}
	})
}

func TestCreateEventValidation(t *testing.T) {
	h := newTestHandler(Options{})
	bigBody := `{"type":"a","payload":{"x":"` + strings.Repeat("a", 262144) + `"}}`

	tests := []struct {
		name     string
		idemKey  string
		body     string
		status   int
		wantCode string
	}{
		{"missing idempotency key", "", orderBody, 400, "validation_error"},
		{"idempotency key too long", strings.Repeat("a", 256), orderBody, 400, "validation_error"},
		{"malformed json", "k", `{`, 400, "invalid_json"},
		{"empty body", "k", ``, 400, "invalid_json"},
		{"unknown field", "k", `{"type":"a","payload":{},"extra":1}`, 400, "invalid_json"},
		{"trailing data", "k", orderBody + `{}`, 400, "invalid_json"},
		{"missing type", "k", `{"payload":{}}`, 400, "validation_error"},
		{"type with whitespace", "k", `{"type":"a b","payload":{}}`, 400, "validation_error"},
		{"missing payload", "k", `{"type":"a"}`, 400, "validation_error"},
		{"null payload", "k", `{"type":"a","payload":null}`, 400, "validation_error"},
		{"array payload", "k", `{"type":"a","payload":[1]}`, 400, "validation_error"},
		{"string payload", "k", `{"type":"a","payload":"x"}`, 400, "validation_error"},
		{"body too large", "k", bigBody, 413, "payload_too_large"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := postEvent(t, h, keyA, tc.idemKey, tc.body)
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, tc.status, rec.Body.String())
			}
			if got := decode[errorBody](t, rec).Error.Code; got != tc.wantCode {
				t.Errorf("code = %q, want %q", got, tc.wantCode)
			}
		})
	}
}

func TestGetEvent(t *testing.T) {
	h := newTestHandler(Options{})
	ev := decode[eventResponse](t, postEvent(t, h, keyA, "key-1", orderBody))
	path := "/v1/events/" + ev.ID

	rec := do(t, h, http.MethodGet, path, keyA, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	got := decode[eventDetailResponse](t, rec)
	if string(got.Payload) != `{"order_id":42}` {
		t.Errorf("payload = %s", got.Payload)
	}
	if len(got.Deliveries) != 1 || got.Deliveries[0].State != "pending" {
		t.Errorf("deliveries = %+v", got.Deliveries)
	}
	if !strings.Contains(rec.Body.String(), `"last_error":null`) {
		t.Errorf("last_error should encode as null: %s", rec.Body.String())
	}

	if rec := do(t, h, http.MethodGet, path, keyB, ""); rec.Code != http.StatusNotFound {
		t.Errorf("other tenant = %d, want 404", rec.Code)
	}
	if rec := do(t, h, http.MethodGet, "/v1/events/nope", keyA, ""); rec.Code != http.StatusNotFound {
		t.Errorf("unknown id = %d, want 404", rec.Code)
	}
}

func TestEventRoutesRequireAuth(t *testing.T) {
	h := newTestHandler(Options{})
	if rec := postEvent(t, h, "", "key-1", orderBody); rec.Code != http.StatusUnauthorized {
		t.Errorf("POST without key = %d, want 401", rec.Code)
	}
	if rec := do(t, h, http.MethodGet, "/v1/events/ev-1", "", ""); rec.Code != http.StatusUnauthorized {
		t.Errorf("GET without key = %d, want 401", rec.Code)
	}
}
