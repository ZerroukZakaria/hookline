package delivery

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/signing"
	"github.com/ZerroukZakaria/hookline/internal/store"
)

var testPolicy = RetryPolicy{Base: 10 * time.Second, Cap: time.Hour, MaxAttempts: 5}

// newTestSender returns a Sender whose retry delays carry no jitter (the full
// computed delay) and which may connect to loopback test servers.
func newTestSender(timeout time.Duration) *Sender {
	s := New(timeout, testPolicy, true)
	s.rand = func() float64 { return 1 }
	return s
}

func testClaim(url string) store.Claim {
	return store.Claim{
		DeliveryID: "d-1", Attempt: 1, EventID: "ev-1", EventType: "order.created",
		EventCreatedAt: time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC),
		Payload:        json.RawMessage(`{"order_id": 42}`),
		EndpointID:     "ep-1", URL: url, Secret: "whsec_test",
	}
}

type captured struct {
	header http.Header
	body   []byte
}

func capturingServer(t *testing.T, status int, respBody string) (*httptest.Server, chan captured) {
	t.Helper()
	ch := make(chan captured, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		ch <- captured{r.Header.Clone(), b}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(respBody))
	}))
	t.Cleanup(srv.Close)
	return srv, ch
}

func TestSendSuccess(t *testing.T) {
	srv, ch := capturingServer(t, 200, "ok")
	s := newTestSender(2 * time.Second)
	fixed := time.Unix(1700000000, 0)
	s.now = func() time.Time { return fixed }

	res := s.Send(context.Background(), testClaim(srv.URL))
	got := <-ch

	if !res.Delivered || res.StatusCode == nil || *res.StatusCode != 200 || res.Error != "" || res.Snippet != "ok" {
		t.Fatalf("result = %+v", res)
	}
	if res.RetryIn != 0 || res.GiveUp || !res.StartedAt.Equal(fixed) || res.Duration <= 0 {
		t.Errorf("timing or retry fields wrong: %+v", res)
	}

	wantBody := `{"id":"ev-1","type":"order.created","created_at":"2026-11-20T10:00:00Z","data":{"order_id":42}}`
	if string(got.body) != wantBody {
		t.Errorf("body = %s\nwant   %s", got.body, wantBody)
	}
	for k, want := range map[string]string{
		"Content-Type":          "application/json",
		signing.HeaderEventID:   "ev-1",
		signing.HeaderEventType: "order.created",
		signing.HeaderTimestamp: "1700000000",
	} {
		if v := got.header.Get(k); v != want {
			t.Errorf("header %s = %q, want %q", k, v, want)
		}
	}
	err := signing.Verify("whsec_test", got.header.Get(signing.HeaderTimestamp),
		got.header.Get(signing.HeaderSignature), got.body, fixed, signing.DefaultTolerance)
	if err != nil {
		t.Errorf("receiver could not verify the signature: %v", err)
	}
}

func TestSendHTTPFailure(t *testing.T) {
	srv, _ := capturingServer(t, 500, "boom")
	res := newTestSender(2*time.Second).Send(context.Background(), testClaim(srv.URL))

	if res.Delivered || res.GiveUp || res.StatusCode == nil || *res.StatusCode != 500 {
		t.Fatalf("result = %+v", res)
	}
	if res.Error != "HTTP 500" || res.Snippet != "boom" || res.RetryIn != 10*time.Second {
		t.Errorf("result = %+v", res)
	}
}

func TestSendRetryDelayGrowsWithAttempts(t *testing.T) {
	srv, _ := capturingServer(t, 500, "")
	s := newTestSender(2 * time.Second)

	want := map[int]time.Duration{1: 10 * time.Second, 2: 20 * time.Second, 3: 40 * time.Second, 4: 80 * time.Second}
	for attempt, delay := range want {
		c := testClaim(srv.URL)
		c.Attempt = attempt
		res := s.Send(context.Background(), c)
		if res.GiveUp || res.RetryIn != delay {
			t.Errorf("attempt %d: GiveUp=%v RetryIn=%v, want retry in %v", attempt, res.GiveUp, res.RetryIn, delay)
		}
	}
}

func TestSendGivesUpOnTheLastAttempt(t *testing.T) {
	srv, _ := capturingServer(t, 500, "boom")
	c := testClaim(srv.URL)
	c.Attempt = testPolicy.MaxAttempts

	res := newTestSender(2*time.Second).Send(context.Background(), c)
	if res.Delivered || !res.GiveUp || res.RetryIn != 0 {
		t.Fatalf("result = %+v, want a final failure with no retry delay", res)
	}
	if res.StatusCode == nil || *res.StatusCode != 500 {
		t.Errorf("status code should still be recorded: %+v", res)
	}
	if !strings.Contains(res.Error, "HTTP 500") || !strings.Contains(res.Error, "giving up after 5 attempts") {
		t.Errorf("Error = %q", res.Error)
	}
}

func TestSendSuccessOnTheLastAttemptIsDelivered(t *testing.T) {
	srv, _ := capturingServer(t, 200, "ok")
	c := testClaim(srv.URL)
	c.Attempt = testPolicy.MaxAttempts

	res := newTestSender(2*time.Second).Send(context.Background(), c)
	if !res.Delivered || res.GiveUp || res.Error != "" {
		t.Errorf("result = %+v", res)
	}
}

func TestSendTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body) // lets the server notice the client disconnecting
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer srv.Close()

	res := newTestSender(50*time.Millisecond).Send(context.Background(), testClaim(srv.URL))
	if res.Delivered || res.StatusCode != nil || !strings.Contains(res.Error, "timeout") {
		t.Errorf("result = %+v", res)
	}
	if res.RetryIn != 10*time.Second {
		t.Errorf("RetryIn = %v", res.RetryIn)
	}
}

func TestSendDoesNotFollowRedirects(t *testing.T) {
	var hits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
	}))
	defer target.Close()
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer redirector.Close()

	res := newTestSender(2*time.Second).Send(context.Background(), testClaim(redirector.URL))
	if res.Delivered || res.StatusCode == nil || *res.StatusCode != 302 || !strings.Contains(res.Error, "HTTP 302") {
		t.Errorf("result = %+v", res)
	}
	if n := hits.Load(); n != 0 {
		t.Errorf("redirect target was hit %d times, want 0", n)
	}
}

func TestSendLimitsResponseSnippet(t *testing.T) {
	srv, _ := capturingServer(t, 200, strings.Repeat("x", 1<<20))
	res := newTestSender(5*time.Second).Send(context.Background(), testClaim(srv.URL))
	if !res.Delivered || len(res.Snippet) != maxSnippetBytes {
		t.Errorf("delivered=%v snippet length=%d, want true and %d", res.Delivered, len(res.Snippet), maxSnippetBytes)
	}
}

func TestSendFreshTimestampPerAttempt(t *testing.T) {
	srv, ch := capturingServer(t, 200, "")
	s := newTestSender(2 * time.Second)
	var n int64
	s.now = func() time.Time { n += 10; return time.Unix(1700000000+n, 0) }

	s.Send(context.Background(), testClaim(srv.URL))
	s.Send(context.Background(), testClaim(srv.URL))
	a, b := <-ch, <-ch

	ta, _ := strconv.ParseInt(a.header.Get(signing.HeaderTimestamp), 10, 64)
	tb, _ := strconv.ParseInt(b.header.Get(signing.HeaderTimestamp), 10, 64)
	if ta == tb {
		t.Errorf("both attempts used timestamp %d", ta)
	}
	if a.header.Get(signing.HeaderSignature) == b.header.Get(signing.HeaderSignature) {
		t.Error("both attempts produced the same signature")
	}
}

func TestSendConnectionFailures(t *testing.T) {
	closed := httptest.NewServer(http.NotFoundHandler())
	closedURL := closed.URL
	closed.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	live, _ := capturingServer(t, 200, "")

	tests := []struct {
		name string
		ctx  context.Context
		url  string
	}{
		{"connection refused", context.Background(), closedURL},
		{"invalid url", context.Background(), "://bad"},
		{"cancelled context", ctx, live.URL},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res := newTestSender(time.Second).Send(tc.ctx, testClaim(tc.url))
			if res.Delivered || res.StatusCode != nil || res.Error == "" || res.RetryIn != 10*time.Second {
				t.Errorf("result = %+v", res)
			}
		})
	}
}
