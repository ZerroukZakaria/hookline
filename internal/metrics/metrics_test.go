package metrics

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

type fakeSource struct {
	stats store.QueueStats
	err   error
}

func (f fakeSource) QueueStats(context.Context) (store.QueueStats, error) { return f.stats, f.err }

func scrape(t *testing.T, m *Metrics) (int, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return rec.Code, rec.Body.String()
}

func requireLine(t *testing.T, body, line string) {
	t.Helper()
	for _, l := range strings.Split(body, "\n") {
		if l == line {
			return
		}
	}
	t.Errorf("metrics output has no line %q", line)
}

func TestQueueGauges(t *testing.T) {
	m := New(fakeSource{stats: store.QueueStats{
		Pending: 7, Due: 4, InFlight: 2, OldestDueSecs: 12.5, OpenCircuits: 1,
	}})
	code, body := scrape(t, m)
	if code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
	for _, line := range []string{
		"hookline_deliveries_pending 7",
		"hookline_deliveries_due 4",
		"hookline_deliveries_in_flight 2",
		"hookline_oldest_due_age_seconds 12.5",
		"hookline_endpoints_circuit_open 1",
	} {
		requireLine(t, body, line)
	}
	if !strings.Contains(body, "go_goroutines") {
		t.Error("Go runtime metrics are missing")
	}
}

func TestAttemptCounters(t *testing.T) {
	m := New(fakeSource{})

	_, body := scrape(t, m)
	for _, o := range outcomes {
		requireLine(t, body, `hookline_delivery_attempts_total{outcome="`+o+`"} 0`)
	}
	requireLine(t, body, "hookline_claim_errors_total 0")

	delivered := store.AttemptResult{Delivered: true, Duration: 40 * time.Millisecond}
	m.AttemptFinished(delivered, nil)
	m.AttemptFinished(delivered, nil)
	m.AttemptFinished(store.AttemptResult{}, nil)
	m.AttemptFinished(store.AttemptResult{GiveUp: true}, nil)
	m.AttemptFinished(delivered, store.ErrLeaseLost)
	m.AttemptFinished(store.AttemptResult{}, errors.New("database down"))
	m.ClaimFailed()
	m.ClaimFailed()

	_, body = scrape(t, m)
	for _, line := range []string{
		`hookline_delivery_attempts_total{outcome="delivered"} 2`,
		`hookline_delivery_attempts_total{outcome="retry"} 1`,
		`hookline_delivery_attempts_total{outcome="dead"} 1`,
		`hookline_delivery_attempts_total{outcome="lease_lost"} 1`,
		`hookline_delivery_attempts_total{outcome="record_error"} 1`,
		`hookline_delivery_attempt_duration_seconds_count{outcome="delivered"} 2`,
		"hookline_claim_errors_total 2",
	} {
		requireLine(t, body, line)
	}
}

func TestClassify(t *testing.T) {
	tests := []struct {
		name string
		res  store.AttemptResult
		err  error
		want string
	}{
		{"delivered", store.AttemptResult{Delivered: true}, nil, OutcomeDelivered},
		{"retry", store.AttemptResult{}, nil, OutcomeRetry},
		{"dead", store.AttemptResult{GiveUp: true}, nil, OutcomeDead},
		{"lease lost wins over a delivered result", store.AttemptResult{Delivered: true}, store.ErrLeaseLost, OutcomeLeaseLost},
		{"wrapped lease lost", store.AttemptResult{}, errors.Join(errors.New("x"), store.ErrLeaseLost), OutcomeLeaseLost},
		{"record error wins over a delivered result", store.AttemptResult{Delivered: true}, errors.New("db"), OutcomeRecordError},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := classify(tc.res, tc.err); got != tc.want {
				t.Errorf("classify = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestScrapeSurvivesDatabaseFailure(t *testing.T) {
	m := New(fakeSource{err: errors.New("database down")})
	m.AttemptFinished(store.AttemptResult{Delivered: true}, nil)

	code, body := scrape(t, m)
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200 even though the queue query failed", code)
	}
	if strings.Contains(body, "hookline_deliveries_pending") {
		t.Error("queue gauges should be omitted when the query fails")
	}
	requireLine(t, body, `hookline_delivery_attempts_total{outcome="delivered"} 1`)
	if !strings.Contains(body, "go_goroutines") {
		t.Error("Go runtime metrics are missing")
	}
}

func TestNilSourceOmitsQueueGauges(t *testing.T) {
	_, body := scrape(t, New(nil))
	if strings.Contains(body, "hookline_deliveries_pending") {
		t.Error("queue gauges present without a source")
	}
}
