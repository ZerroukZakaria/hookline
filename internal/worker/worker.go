// Package worker runs the delivery loop: claim, send, record.
package worker

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

type Store interface {
	ClaimDeliveries(ctx context.Context, limit int, lease time.Duration) ([]store.Claim, error)
	CompleteDelivery(ctx context.Context, c store.Claim, r store.AttemptResult) error
}

type Sender interface {
	Send(ctx context.Context, c store.Claim) store.AttemptResult
}

// Recorder receives worker events for metrics. Implementations must be safe
// for concurrent use.
type Recorder interface {
	// AttemptFinished is called after every delivery attempt with its result
	// and the error, if any, from recording that result.
	AttemptFinished(res store.AttemptResult, recordErr error)
	// ClaimFailed is called when claiming deliveries fails.
	ClaimFailed()
}

type nopRecorder struct{}

func (nopRecorder) AttemptFinished(store.AttemptResult, error) {}
func (nopRecorder) ClaimFailed()                               {}

type Options struct {
	Concurrency  int
	Lease        time.Duration
	PollInterval time.Duration // average pause between claim attempts while idle
	Logger       *slog.Logger
	Recorder     Recorder // optional
}

const completeTimeout = 10 * time.Second

type runner struct {
	st     Store
	sender Sender
	opts   Options
	log    *slog.Logger
	rec    Recorder
	rnd    func() float64 // in [0, 1); injectable for tests
}

// Run starts opts.Concurrency workers and blocks until ctx is cancelled and
// every delivery already in flight has been sent and recorded.
func Run(ctx context.Context, st Store, sender Sender, opts Options) {
	if opts.Concurrency < 1 {
		opts.Concurrency = 1
	}
	log := opts.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	var rec Recorder = nopRecorder{}
	if opts.Recorder != nil {
		rec = opts.Recorder
	}
	r := &runner{st: st, sender: sender, opts: opts, log: log, rec: rec, rnd: rand.Float64}

	var wg sync.WaitGroup
	for i := 0; i < opts.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.loop(ctx)
		}()
	}
	wg.Wait()
}

func (r *runner) loop(ctx context.Context) {
	for ctx.Err() == nil {
		claims, err := r.st.ClaimDeliveries(ctx, 1, r.opts.Lease)
		if err != nil {
			if ctx.Err() == nil {
				r.rec.ClaimFailed()
				r.log.Error("claim failed", "error", err)
			}
			r.sleep(ctx)
			continue
		}
		if len(claims) == 0 {
			r.sleep(ctx)
			continue
		}
		for _, c := range claims {
			r.process(ctx, c)
		}
	}
}

// jittered spreads d over [d/2, 3d/2) so the average stays d. Workers that
// start together then stop polling the database in lockstep. rnd returns
// values in [0, 1).
func jittered(d time.Duration, rnd func() float64) time.Duration {
	if d <= 0 {
		return d
	}
	return d/2 + time.Duration(rnd()*float64(d))
}

func (r *runner) sleep(ctx context.Context) {
	t := time.NewTimer(jittered(r.opts.PollInterval, r.rnd))
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// process sends one claimed delivery and records the outcome. Shutdown must
// abort neither the request already underway (the HTTP client's own timeout
// bounds it) nor the write that records its result, so both use a context
// detached from cancellation.
func (r *runner) process(ctx context.Context, c store.Claim) {
	work := context.WithoutCancel(ctx)
	res := r.sender.Send(work, c)

	cctx, cancel := context.WithTimeout(work, completeTimeout)
	defer cancel()
	err := r.st.CompleteDelivery(cctx, c, res)
	r.rec.AttemptFinished(res, err)

	attrs := []any{
		"delivery_id", c.DeliveryID, "attempt", c.Attempt,
		"duration_ms", res.Duration.Milliseconds(),
	}
	if res.StatusCode != nil {
		attrs = append(attrs, "status", *res.StatusCode)
	}
	switch {
	case errors.Is(err, store.ErrLeaseLost):
		r.log.Warn("lease lost; result not applied", attrs...)
	case err != nil:
		r.log.Error("could not record delivery result; it will be retried after the lease expires",
			append(attrs, "error", err)...)
	case res.Delivered:
		r.log.Info("delivered", attrs...)
	default:
		r.log.Warn("delivery failed", append(attrs, "error", res.Error)...)
	}
}
