package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

// memEndpoints is an in-memory EndpointStore that enforces the same tenant scoping as the real one.
type memEndpoints struct {
	seq  int
	rows map[string]memRow
}

type memRow struct {
	appID string
	ep    store.Endpoint
}

func newMemEndpoints() *memEndpoints { return &memEndpoints{rows: map[string]memRow{}} }

func (m *memEndpoints) CreateEndpoint(_ context.Context, appID, url, secret string, types []string) (store.Endpoint, error) {
	m.seq++
	if types == nil {
		types = []string{}
	}
	ep := store.Endpoint{
		ID: fmt.Sprintf("ep-%d", m.seq), URL: url, Secret: secret,
		EventTypes: types, Enabled: true, CreatedAt: time.Now().UTC(),
	}
	m.rows[ep.ID] = memRow{appID, ep}
	return ep, nil
}

func (m *memEndpoints) ListEndpoints(_ context.Context, appID string) ([]store.Endpoint, error) {
	list := []store.Endpoint{}
	for _, r := range m.rows {
		if r.appID == appID {
			list = append(list, r.ep)
		}
	}
	return list, nil
}

func (m *memEndpoints) GetEndpoint(_ context.Context, appID, id string) (store.Endpoint, error) {
	r, ok := m.rows[id]
	if !ok || r.appID != appID {
		return store.Endpoint{}, store.ErrNotFound
	}
	return r.ep, nil
}

func (m *memEndpoints) UpdateEndpoint(_ context.Context, appID, id string, p store.EndpointPatch) (store.Endpoint, error) {
	r, ok := m.rows[id]
	if !ok || r.appID != appID {
		return store.Endpoint{}, store.ErrNotFound
	}
	if p.URL != nil {
		r.ep.URL = *p.URL
	}
	if p.EventTypes != nil {
		r.ep.EventTypes = p.EventTypes
	}
	if p.Enabled != nil {
		r.ep.Enabled = *p.Enabled
	}
	m.rows[id] = r
	return r.ep, nil
}

func (m *memEndpoints) DeleteEndpoint(_ context.Context, appID, id string) error {
	r, ok := m.rows[id]
	if !ok || r.appID != appID {
		return store.ErrNotFound
	}
	delete(m.rows, id)
	return nil
}

const (
	keyA = "good-key"  // app-1
	keyB = "other-key" // app-2
)

func newTestHandler(opts Options) http.Handler {
	return NewHandler(fakeStore{memEndpoints: newMemEndpoints(), memEvents: newMemEvents()}, opts)
}

func do(t *testing.T, h http.Handler, method, path, key, body string) *httptest.ResponseRecorder {
	t.Helper()
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, rdr)
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("decode %q: %v", rec.Body.String(), err)
	}
	return v
}

func mustCreate(t *testing.T, h http.Handler, key, body string) endpointResponse {
	t.Helper()
	rec := do(t, h, http.MethodPost, "/v1/endpoints", key, body)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d, body %s", rec.Code, rec.Body.String())
	}
	return decode[endpointResponse](t, rec)
}

func TestCreateEndpoint(t *testing.T) {
	h := newTestHandler(Options{})
	rec := do(t, h, http.MethodPost, "/v1/endpoints", keyA,
		`{"url":"https://example.com/hook","event_types":["order.created"]}`)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Location"); got != "/v1/endpoints/ep-1" {
		t.Errorf("Location = %q", got)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", got)
	}
	ep := decode[endpointResponse](t, rec)
	if !strings.HasPrefix(ep.Secret, "whsec_") {
		t.Errorf("secret = %q, want whsec_ prefix", ep.Secret)
	}
	if !ep.Enabled || len(ep.EventTypes) != 1 {
		t.Errorf("unexpected body: %+v", ep)
	}
}

func TestSecretOnlyOnCreate(t *testing.T) {
	h := newTestHandler(Options{})
	ep := mustCreate(t, h, keyA, `{"url":"https://example.com/hook"}`)

	for _, path := range []string{"/v1/endpoints/" + ep.ID, "/v1/endpoints"} {
		rec := do(t, h, http.MethodGet, path, keyA, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s = %d", path, rec.Code)
		}
		if strings.Contains(rec.Body.String(), "secret") {
			t.Errorf("GET %s leaked a secret field: %s", path, rec.Body.String())
		}
	}
}

func TestCreateValidation(t *testing.T) {
	h := newTestHandler(Options{})
	tests := []struct {
		name     string
		body     string
		status   int
		wantCode string
	}{
		{"malformed json", `{`, 400, "invalid_json"},
		{"empty body", ``, 400, "invalid_json"},
		{"unknown field", `{"url":"https://a.com","bogus":1}`, 400, "invalid_json"},
		{"trailing data", `{"url":"https://a.com"}{}`, 400, "invalid_json"},
		{"http url by default", `{"url":"http://a.com/x"}`, 400, "validation_error"},
		{"missing url", `{}`, 400, "validation_error"},
		{"bad event type", `{"url":"https://a.com/x","event_types":["a b"]}`, 400, "validation_error"},
		{"body too large", `{"url":"https://a.com/` + strings.Repeat("a", 70000) + `"}`, 413, "payload_too_large"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := do(t, h, http.MethodPost, "/v1/endpoints", keyA, tc.body)
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, tc.status, rec.Body.String())
			}
			if got := decode[errorBody](t, rec).Error.Code; got != tc.wantCode {
				t.Errorf("code = %q, want %q", got, tc.wantCode)
			}
		})
	}
}

func TestAllowHTTPOption(t *testing.T) {
	h := newTestHandler(Options{AllowHTTPEndpoints: true})
	rec := do(t, h, http.MethodPost, "/v1/endpoints", keyA, `{"url":"http://localhost:9000/hook"}`)
	if rec.Code != http.StatusCreated {
		t.Errorf("status = %d, want 201 when http is allowed", rec.Code)
	}
}

func TestListEndpoints(t *testing.T) {
	h := newTestHandler(Options{})

	rec := do(t, h, http.MethodGet, "/v1/endpoints", keyA, "")
	if got := strings.TrimSpace(rec.Body.String()); rec.Code != 200 || got != "[]" {
		t.Fatalf("empty list = (%d, %q), want (200, [])", rec.Code, got)
	}

	mustCreate(t, h, keyA, `{"url":"https://example.com/hook"}`)
	rec = do(t, h, http.MethodGet, "/v1/endpoints", keyA, "")
	if list := decode[[]endpointResponse](t, rec); len(list) != 1 {
		t.Errorf("list length = %d, want 1", len(list))
	}
}

func TestTenantIsolation(t *testing.T) {
	h := newTestHandler(Options{})
	ep := mustCreate(t, h, keyA, `{"url":"https://example.com/hook"}`)
	path := "/v1/endpoints/" + ep.ID

	for _, tc := range []struct{ method, body string }{
		{http.MethodGet, ""},
		{http.MethodPatch, `{"enabled":false}`},
		{http.MethodDelete, ""},
	} {
		rec := do(t, h, tc.method, path, keyB, tc.body)
		if rec.Code != http.StatusNotFound {
			t.Errorf("%s as other tenant = %d, want 404", tc.method, rec.Code)
		}
	}

	rec := do(t, h, http.MethodGet, "/v1/endpoints", keyB, "")
	if got := strings.TrimSpace(rec.Body.String()); got != "[]" {
		t.Errorf("other tenant list = %q, want []", got)
	}
	if rec := do(t, h, http.MethodGet, path, keyA, ""); rec.Code != http.StatusOK {
		t.Errorf("owner lost access: %d", rec.Code)
	}
}

func TestPatchEndpoint(t *testing.T) {
	h := newTestHandler(Options{})
	ep := mustCreate(t, h, keyA, `{"url":"https://example.com/hook","event_types":["a"]}`)
	path := "/v1/endpoints/" + ep.ID

	rec := do(t, h, http.MethodPatch, path, keyA, `{"enabled":false}`)
	got := decode[endpointResponse](t, rec)
	if rec.Code != 200 || got.Enabled || len(got.EventTypes) != 1 {
		t.Errorf("disable = (%d, %+v); event types should be untouched", rec.Code, got)
	}

	rec = do(t, h, http.MethodPatch, path, keyA, `{"event_types":[]}`)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"event_types":[]`) {
		t.Errorf("clearing event types = (%d, %s)", rec.Code, rec.Body.String())
	}

	for name, body := range map[string]string{
		"empty patch": `{}`,
		"http url":    `{"url":"http://example.com"}`,
		"bad types":   `{"event_types":["a b"]}`,
	} {
		if rec := do(t, h, http.MethodPatch, path, keyA, body); rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status = %d, want 400", name, rec.Code)
		}
	}
}

func TestDeleteEndpoint(t *testing.T) {
	h := newTestHandler(Options{})
	ep := mustCreate(t, h, keyA, `{"url":"https://example.com/hook"}`)
	path := "/v1/endpoints/" + ep.ID

	if rec := do(t, h, http.MethodDelete, path, keyA, ""); rec.Code != http.StatusNoContent {
		t.Fatalf("delete = %d, want 204", rec.Code)
	}
	if rec := do(t, h, http.MethodGet, path, keyA, ""); rec.Code != http.StatusNotFound {
		t.Errorf("get after delete = %d, want 404", rec.Code)
	}
	if rec := do(t, h, http.MethodDelete, path, keyA, ""); rec.Code != http.StatusNotFound {
		t.Errorf("second delete = %d, want 404", rec.Code)
	}
}
