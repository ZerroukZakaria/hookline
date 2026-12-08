package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestPercentile(t *testing.T) {
	var l []time.Duration
	for i := 1; i <= 100; i++ {
		l = append(l, time.Duration(i)*time.Millisecond)
	}
	for p, want := range map[float64]time.Duration{
		0: time.Millisecond, 0.50: 50 * time.Millisecond, 0.95: 95 * time.Millisecond,
		0.99: 99 * time.Millisecond, 1: 100 * time.Millisecond,
	} {
		if got := percentile(l, p); got != want {
			t.Errorf("percentile(%v) = %v, want %v", p, got, want)
		}
	}
	if got := percentile(nil, 0.5); got != 0 {
		t.Errorf("percentile of nothing = %v, want 0", got)
	}
	if got := percentile([]time.Duration{7 * time.Millisecond}, 0.99); got != 7*time.Millisecond {
		t.Errorf("percentile of one sample = %v, want 7ms", got)
	}
}

func TestDueOffset(t *testing.T) {
	if got := dueOffset(50, 100); got != 500*time.Millisecond {
		t.Errorf("dueOffset(50, 100) = %v, want 500ms", got)
	}
	if got := dueOffset(0, 100); got != 0 {
		t.Errorf("dueOffset(0, 100) = %v, want 0", got)
	}
}

func TestConfigValidate(t *testing.T) {
	good := config{apiKey: "k", dbURL: "postgres://x", events: 1, clients: 1, endpoints: 1}
	if err := good.validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	for name, mutate := range map[string]func(*config){
		"no key":        func(c *config) { c.apiKey = "" },
		"no db":         func(c *config) { c.dbURL = "" },
		"no events":     func(c *config) { c.events = 0 },
		"no clients":    func(c *config) { c.clients = 0 },
		"no endpoints":  func(c *config) { c.endpoints = 0 },
		"negative rate": func(c *config) { c.rate = -1 },
	} {
		c := good
		mutate(&c)
		if err := c.validate(); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestSinkCountsPostsOnly(t *testing.T) {
	s := &sink{}
	post := httptest.NewRecorder()
	s.ServeHTTP(post, httptest.NewRequest(http.MethodPost, "/hook/0", strings.NewReader(`{}`)))
	if post.Code != http.StatusOK || s.count.Load() != 1 {
		t.Fatalf("POST = %d, count %d; want 200 and 1", post.Code, s.count.Load())
	}
	get := httptest.NewRecorder()
	s.ServeHTTP(get, httptest.NewRequest(http.MethodGet, "/hook/0", nil))
	if get.Code != http.StatusMethodNotAllowed || s.count.Load() != 1 {
		t.Errorf("GET = %d, count %d; want 405 and 1", get.Code, s.count.Load())
	}
}

func TestCreateEndpoint(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			URL string `json:"url"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if r.Header.Get("Authorization") != "Bearer test-key" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if !strings.HasPrefix(body.URL, "http://") {
			http.Error(w, `{"error":{"code":"validation_error"}}`, http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"ep-1","url":"` + body.URL + `"}`))
	}))
	defer srv.Close()

	a := newAPIClient(srv.URL, "test-key", 2)
	id, err := a.createEndpoint(context.Background(), "http://127.0.0.1:9200/hook/0")
	if err != nil || id != "ep-1" {
		t.Fatalf("createEndpoint = (%q, %v), want ep-1", id, err)
	}
	if _, err := a.createEndpoint(context.Background(), "ftp://nope"); err == nil || !strings.Contains(err.Error(), "HTTP 400") {
		t.Errorf("a rejected endpoint should surface the HTTP status, got %v", err)
	}
	bad := newAPIClient(srv.URL, "wrong-key", 2)
	if _, err := bad.createEndpoint(context.Background(), "http://x"); err == nil || !strings.Contains(err.Error(), "HTTP 401") {
		t.Errorf("a wrong key should surface HTTP 401, got %v", err)
	}
}

func TestIngestCountsSuccessesAndFailures(t *testing.T) {
	var mu sync.Mutex
	keys := map[string]bool{}
	var auth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		keys[r.Header.Get("Idempotency-Key")] = true
		auth = r.Header.Get("Authorization")
		mu.Unlock()
		var body struct {
			Payload struct {
				N int `json:"n"`
			} `json:"payload"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Payload.N%10 == 0 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	res := ingest(context.Background(), newAPIClient(srv.URL, "test-key", 4), 50, 4, 0, "t1")
	if res.Sent != 45 || res.Failed != 5 {
		t.Errorf("sent %d, failed %d; want 45 and 5", res.Sent, res.Failed)
	}
	if len(res.Latencies) != 45 || !sort.SliceIsSorted(res.Latencies, func(i, j int) bool { return res.Latencies[i] < res.Latencies[j] }) {
		t.Errorf("latencies: %d samples, sorted=%v; want 45 sorted samples", len(res.Latencies),
			sort.SliceIsSorted(res.Latencies, func(i, j int) bool { return res.Latencies[i] < res.Latencies[j] }))
	}
	mu.Lock()
	defer mu.Unlock()
	if len(keys) != 50 {
		t.Errorf("%d distinct idempotency keys, want 50 (one per event)", len(keys))
	}
	if auth != "Bearer test-key" {
		t.Errorf("Authorization = %q", auth)
	}
}

func TestIngestRespectsTheRateLimit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	// 40 events at 200/s are scheduled over 195 ms; unthrottled they would take a few ms.
	res := ingest(context.Background(), newAPIClient(srv.URL, "k", 4), 40, 4, 200, "t2")
	if res.Sent != 40 {
		t.Fatalf("sent %d, want 40", res.Sent)
	}
	if res.Elapsed < 150*time.Millisecond {
		t.Errorf("elapsed %v, want at least 150ms when limited to 200 events/s", res.Elapsed)
	}
}

func TestMarkdownRow(t *testing.T) {
	var lat []time.Duration
	for i := 1; i <= 100; i++ {
		lat = append(lat, time.Duration(i)*time.Millisecond)
	}
	r := report{
		Label: "workers=5", Endpoints: 2,
		Ingest: ingestResult{Sent: 100, Elapsed: 2 * time.Second, Latencies: lat},
		Deliveries: deliveryStats{
			Delivered: 200, DrainSpan: 4, P50: 0.25, P95: 0.9, P99: 0.99,
		},
	}
	want := "| workers=5 | 100 | 2 | 50 | 50.0 / 95.0 / 99.0 | 200 | 50 | 0.250 / 0.900 / 0.990 | 0 |"
	if got := markdownRow(r); got != want {
		t.Errorf("row =\n%s\nwant\n%s", got, want)
	}
	if cols := strings.Count(markdownRow(r), "|") - 1; cols != strings.Count(strings.Split(markdownHeader, "\n")[0], "|")-1 {
		t.Errorf("the row and the header have different column counts")
	}
}

func TestRatesAreZeroWithoutData(t *testing.T) {
	var r report
	if r.ingestRate() != 0 || r.deliveryRate() != 0 {
		t.Errorf("rates = %v, %v; want 0 with no data", r.ingestRate(), r.deliveryRate())
	}
}
