package main

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/signing"
)

const testSecret = "whsec_test"

func newTestHandler(o options) (http.Handler, *bytes.Buffer) {
	var buf bytes.Buffer
	o.secret = testSecret
	return newHandler(o, slog.New(slog.NewJSONHandler(&buf, nil))), &buf
}

func signedRequest(ts time.Time, eventID, body string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/hook", strings.NewReader(body))
	req.Header.Set(signing.HeaderEventID, eventID)
	req.Header.Set(signing.HeaderEventType, "order.created")
	req.Header.Set(signing.HeaderTimestamp, strconv.FormatInt(ts.Unix(), 10))
	req.Header.Set(signing.HeaderSignature, signing.Sign(testSecret, ts, []byte(body)))
	return req
}

func serve(h http.Handler, req *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestAcceptsValidSignature(t *testing.T) {
	h, logs := newTestHandler(options{})
	rec := serve(h, signedRequest(time.Now(), "ev-1", `{"a":1}`))
	if rec.Code != 200 || rec.Body.String() != "ok" {
		t.Fatalf("response = %d %q", rec.Code, rec.Body.String())
	}
	if !strings.Contains(logs.String(), `"duplicate":false`) {
		t.Errorf("log = %s", logs)
	}
}

func TestFlagsDuplicates(t *testing.T) {
	h, logs := newTestHandler(options{})
	serve(h, signedRequest(time.Now(), "ev-1", `{"a":1}`))
	serve(h, signedRequest(time.Now(), "ev-1", `{"a":1}`))
	if !strings.Contains(logs.String(), `"duplicate":true`) {
		t.Errorf("second delivery of the same event was not flagged: %s", logs)
	}
}

func TestRejectsBadSignatures(t *testing.T) {
	h, _ := newTestHandler(options{})

	tampered := signedRequest(time.Now(), "ev-1", `{"a":1}`)
	tampered.Body = httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"a":2}`)).Body
	if rec := serve(h, tampered); rec.Code != 401 {
		t.Errorf("tampered body = %d, want 401", rec.Code)
	}

	if rec := serve(h, signedRequest(time.Now().Add(-time.Hour), "ev-1", `{"a":1}`)); rec.Code != 401 {
		t.Errorf("stale timestamp = %d, want 401", rec.Code)
	}

	unsigned := httptest.NewRequest(http.MethodPost, "/hook", strings.NewReader(`{}`))
	if rec := serve(h, unsigned); rec.Code != 401 {
		t.Errorf("unsigned = %d, want 401", rec.Code)
	}
}

func TestMethodNotAllowed(t *testing.T) {
	h, _ := newTestHandler(options{})
	if rec := serve(h, httptest.NewRequest(http.MethodGet, "/hook", nil)); rec.Code != 405 {
		t.Errorf("GET = %d, want 405", rec.Code)
	}
}

func TestFailFirstCountsOnlyVerifiedRequests(t *testing.T) {
	h, _ := newTestHandler(options{failFirst: 2})
	bad := httptest.NewRequest(http.MethodPost, "/hook", strings.NewReader(`{}`))

	want := []int{401, 500, 500, 200, 200}
	reqs := []*http.Request{bad,
		signedRequest(time.Now(), "ev-1", `{}`), signedRequest(time.Now(), "ev-1", `{}`),
		signedRequest(time.Now(), "ev-1", `{}`), signedRequest(time.Now(), "ev-2", `{}`)}
	for i, req := range reqs {
		if got := serve(h, req).Code; got != want[i] {
			t.Errorf("request %d = %d, want %d", i+1, got, want[i])
		}
	}
}

func TestFailRate(t *testing.T) {
	always, _ := newTestHandler(options{failRate: 1})
	if rec := serve(always, signedRequest(time.Now(), "ev-1", `{}`)); rec.Code != 500 {
		t.Errorf("fail-rate 1 = %d, want 500", rec.Code)
	}
	never, _ := newTestHandler(options{failRate: 0})
	if rec := serve(never, signedRequest(time.Now(), "ev-1", `{}`)); rec.Code != 200 {
		t.Errorf("fail-rate 0 = %d, want 200", rec.Code)
	}
	deterministic, _ := newTestHandler(options{failRate: 0.5, rand: func() float64 { return 0.49 }})
	if rec := serve(deterministic, signedRequest(time.Now(), "ev-1", `{}`)); rec.Code != 500 {
		t.Errorf("roll below the rate = %d, want 500", rec.Code)
	}
}

func TestDelay(t *testing.T) {
	h, _ := newTestHandler(options{delay: 40 * time.Millisecond})
	start := time.Now()
	serve(h, signedRequest(time.Now(), "ev-1", `{}`))
	if d := time.Since(start); d < 40*time.Millisecond {
		t.Errorf("responded after %v, want at least 40ms", d)
	}
}
