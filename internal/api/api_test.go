package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ZerroukZakaria/hookline/internal/auth"
	"github.com/ZerroukZakaria/hookline/internal/store"
)

type fakeStore struct {
	pingErr   error
	lookupErr error
}

func (f fakeStore) Ping(context.Context) error { return f.pingErr }

func (f fakeStore) ApplicationIDByKeyHash(_ context.Context, h []byte) (string, error) {
	if f.lookupErr != nil {
		return "", f.lookupErr
	}
	if bytes.Equal(h, auth.Hash("good-key")) {
		return "app-1", nil
	}
	return "", store.ErrNotFound
}

func TestReadyz(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want int
	}{
		{"database up", nil, http.StatusOK},
		{"database down", errors.New("boom"), http.StatusServiceUnavailable},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
			NewHandler(fakeStore{pingErr: tc.err}).ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Errorf("status = %d, want %d", rec.Code, tc.want)
			}
		})
	}
}

func TestAuth(t *testing.T) {
	tests := []struct {
		name       string
		header     string
		lookupErr  error
		wantStatus int
		wantCode   string
	}{
		{"no header", "", nil, 401, "unauthorized"},
		{"wrong scheme", "Basic abc", nil, 401, "unauthorized"},
		{"unknown key", "Bearer nope", nil, 401, "unauthorized"},
		{"database failure", "Bearer good-key", errors.New("boom"), 500, "internal_error"},
		{"valid key", "Bearer good-key", nil, 200, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/v1/whoami", nil)
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			NewHandler(fakeStore{lookupErr: tc.lookupErr}).ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d", rec.Code, tc.wantStatus)
			}
			if tc.wantCode != "" {
				var body errorBody
				if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
					t.Fatalf("decode error body: %v", err)
				}
				if body.Error.Code != tc.wantCode {
					t.Errorf("error code = %q, want %q", body.Error.Code, tc.wantCode)
				}
				return
			}
			var ok map[string]string
			if err := json.Unmarshal(rec.Body.Bytes(), &ok); err != nil {
				t.Fatalf("decode body: %v", err)
			}
			if ok["application_id"] != "app-1" {
				t.Errorf("application_id = %q, want app-1", ok["application_id"])
			}
		})
	}
}