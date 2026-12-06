// Package metrics exposes Prometheus metrics for the delivery worker and the queue.
package metrics

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

// Outcome label values of hookline_delivery_attempts_total.
const (
	OutcomeDelivered   = "delivered"    // the receiver answered 2xx
	OutcomeRetry       = "retry"        // failed; will be retried
	OutcomeDead        = "dead"         // failed; the retry budget is exhausted
	OutcomeLeaseLost   = "lease_lost"   // the result was not applied: another worker owns the delivery
	OutcomeRecordError = "record_error" // the result could not be written to the database
)

var outcomes = []string{OutcomeDelivered, OutcomeRetry, OutcomeDead, OutcomeLeaseLost, OutcomeRecordError}

const scrapeTimeout = 3 * time.Second

// QueueSource provides a snapshot of the delivery queue.
type QueueSource interface {
	QueueStats(ctx context.Context) (store.QueueStats, error)
}

// Metrics owns the registry. It implements worker.Recorder.
type Metrics struct {
	reg             *prometheus.Registry
	attempts        *prometheus.CounterVec
	attemptDuration *prometheus.HistogramVec
	claimErrors     prometheus.Counter
}

// New creates the metrics. src may be nil, which omits the queue gauges.
func New(src QueueSource) *Metrics {
	m := &Metrics{
		reg: prometheus.NewRegistry(),
		attempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hookline_delivery_attempts_total",
			Help: "Delivery attempts by outcome.",
		}, []string{"outcome"}),
		attemptDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "hookline_delivery_attempt_duration_seconds",
			Help:    "Duration of the HTTP request of a delivery attempt, by outcome.",
			Buckets: prometheus.DefBuckets,
		}, []string{"outcome"}),
		claimErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "hookline_claim_errors_total",
			Help: "Failed attempts to claim deliveries from the database.",
		}),
	}
	// Create every series up front so dashboards see zeros instead of gaps.
	for _, o := range outcomes {
		m.attempts.WithLabelValues(o)
		m.attemptDuration.WithLabelValues(o)
	}
	m.reg.MustRegister(
		m.attempts, m.attemptDuration, m.claimErrors,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	if src != nil {
		m.reg.MustRegister(newQueueCollector(src))
	}
	return m
}

// Handler serves the metrics in the Prometheus text format. A failing database
// does not take the endpoint down: the queue gauges are omitted and the rest is served.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{ErrorHandling: promhttp.ContinueOnError})
}

// AttemptFinished records one delivery attempt. recordErr is the error, if
// any, from writing the result to the database.
func (m *Metrics) AttemptFinished(res store.AttemptResult, recordErr error) {
	outcome := classify(res, recordErr)
	m.attempts.WithLabelValues(outcome).Inc()
	m.attemptDuration.WithLabelValues(outcome).Observe(res.Duration.Seconds())
}

// ClaimFailed records a failed attempt to claim deliveries.
func (m *Metrics) ClaimFailed() { m.claimErrors.Inc() }

func classify(res store.AttemptResult, recordErr error) string {
	switch {
	case errors.Is(recordErr, store.ErrLeaseLost):
		return OutcomeLeaseLost
	case recordErr != nil:
		return OutcomeRecordError
	case res.Delivered:
		return OutcomeDelivered
	case res.GiveUp:
		return OutcomeDead
	default:
		return OutcomeRetry
	}
}

// queueCollector reads the queue gauges with a single query per scrape.
type queueCollector struct {
	src          QueueSource
	pending      *prometheus.Desc
	due          *prometheus.Desc
	inFlight     *prometheus.Desc
	oldestDue    *prometheus.Desc
	openCircuits *prometheus.Desc
	failure      *prometheus.Desc
}

func newQueueCollector(src QueueSource) *queueCollector {
	desc := func(name, help string) *prometheus.Desc { return prometheus.NewDesc(name, help, nil, nil) }
	return &queueCollector{
		src:          src,
		pending:      desc("hookline_deliveries_pending", "Deliveries waiting to be delivered, including scheduled retries."),
		due:          desc("hookline_deliveries_due", "Pending deliveries that a worker could claim right now."),
		inFlight:     desc("hookline_deliveries_in_flight", "Deliveries currently leased to a worker."),
		oldestDue:    desc("hookline_oldest_due_age_seconds", "How long the oldest claimable delivery has been due (0 when none)."),
		openCircuits: desc("hookline_endpoints_circuit_open", "Endpoints currently paused by the circuit breaker."),
		failure:      desc("hookline_queue_stats_error", "Queue statistics could not be read from the database."),
	}
}

func (c *queueCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.pending
	ch <- c.due
	ch <- c.inFlight
	ch <- c.oldestDue
	ch <- c.openCircuits
	ch <- c.failure
}

func (c *queueCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), scrapeTimeout)
	defer cancel()

	s, err := c.src.QueueStats(ctx)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(c.failure, err)
		return
	}
	gauge := func(d *prometheus.Desc, v float64) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v)
	}
	gauge(c.pending, float64(s.Pending))
	gauge(c.due, float64(s.Due))
	gauge(c.inFlight, float64(s.InFlight))
	gauge(c.oldestDue, s.OldestDueSecs)
	gauge(c.openCircuits, float64(s.OpenCircuits))
}
