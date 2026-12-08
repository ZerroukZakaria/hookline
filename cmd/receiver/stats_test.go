package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

func getStats(t *testing.T, h http.Handler) (statsResponse, string) {
	t.Helper()
	rec := serve(h, httptest.NewRequest(http.MethodGet, "/stats", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /stats = %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	var s statsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &s); err != nil {
		t.Fatalf("decode %q: %v", rec.Body.String(), err)
	}
	return s, rec.Body.String()
}

func TestStatsCountsAcksAndDuplicateAcks(t *testing.T) {
	h, _ := newTestHandler(options{})
	serve(h, signedRequest(time.Now(), "ev-1", `{}`))
	serve(h, signedRequest(time.Now(), "ev-1", `{}`))
	serve(h, signedRequest(time.Now(), "ev-2", `{}`))

	s, _ := getStats(t, h)
	if s.Requests != 3 || s.UniqueEvents != 2 || s.AckedEvents != 2 || s.DuplicateAcks != 1 {
		t.Errorf("stats = %+v, want 3 requests, 2 unique, 2 acked, 1 duplicate ack", s)
	}
	if !slices.Equal(s.AckedEventIDs, []string{"ev-1", "ev-2"}) {
		t.Errorf("acked ids = %v, want [ev-1 ev-2]", s.AckedEventIDs)
	}
}

func TestStatsDoNotCountFailedResponsesAsAcks(t *testing.T) {
	h, _ := newTestHandler(options{failFirst: 1})
	if rec := serve(h, signedRequest(time.Now(), "ev-1", `{}`)); rec.Code != 500 {
		t.Fatalf("first response = %d, want 500", rec.Code)
	}
	if rec := serve(h, signedRequest(time.Now(), "ev-1", `{}`)); rec.Code != 200 {
		t.Fatalf("second response = %d, want 200", rec.Code)
	}

	s, _ := getStats(t, h)
	if s.Requests != 2 || s.UniqueEvents != 1 || s.AckedEvents != 1 || s.DuplicateAcks != 0 {
		t.Errorf("stats = %+v, want 2 requests, 1 unique, 1 acked, no duplicate acks (the retry follows a failure)", s)
	}
}

func TestStatsIgnoreUnverifiedRequestsAndEncodeEmptyListAsArray(t *testing.T) {
	h, _ := newTestHandler(options{})
	unsigned := httptest.NewRequest(http.MethodPost, "/hook", strings.NewReader(`{}`))
	if rec := serve(h, unsigned); rec.Code != 401 {
		t.Fatalf("unsigned = %d, want 401", rec.Code)
	}

	s, raw := getStats(t, h)
	if s.Requests != 0 || s.UniqueEvents != 0 || s.AckedEvents != 0 {
		t.Errorf("stats = %+v, want all zeros", s)
	}
	if !strings.Contains(raw, `"acked_event_ids":[]`) {
		t.Errorf("an empty list must encode as [], got %s", raw)
	}
}

func TestStatsRejectsOtherMethods(t *testing.T) {
	h, _ := newTestHandler(options{})
	req := httptest.NewRequest(http.MethodPost, "/stats", strings.NewReader(`{}`))
	if rec := serve(h, req); rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST /stats = %d, want 405", rec.Code)
	}
}
