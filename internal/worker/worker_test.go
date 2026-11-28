package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

type completion struct {
	claim  store.Claim
	res    store.AttemptResult
	ctxErr error // error of the context CompleteDelivery was called with
}

type fakeStore struct {
	mu          sync.Mutex
	queue       []store.Claim
	claimErrs   int // the first N claim calls fail
	claimCalls  int
	completed   []completion
	completeErr func(store.Claim) error
}

func (f *fakeStore) ClaimDeliveries(ctx context.Context, limit int, _ time.Duration) ([]store.Claim, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.claimCalls++
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if f.claimErrs > 0 {
		f.claimErrs--
		return nil, errors.New("database unavailable")
	}
	n := min(limit, len(f.queue))
	out := append([]store.Claim(nil), f.queue[:n]...)
	f.queue = f.queue[n:]
	return out, nil
}

func (f *fakeStore) CompleteDelivery(ctx context.Context, c store.Claim, r store.AttemptResult) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.completed = append(f.completed, completion{c, r, ctx.Err()})
	if f.completeErr != nil {
		return f.completeErr(c)
	}
	return nil
}

func (f *fakeStore) completedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.completed)
}

func (f *fakeStore) queueLen() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.queue)
}

func (f *fakeStore) claimCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.claimCalls
}

func (f *fakeStore) snapshot() []completion {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]completion(nil), f.completed...)
}

type fakeSender func(ctx context.Context, c store.Claim) store.AttemptResult

func (f fakeSender) Send(ctx context.Context, c store.Claim) store.AttemptResult { return f(ctx, c) }

func makeClaims(n int) []store.Claim {
	out := make([]store.Claim, n)
	for i := range out {
		out[i] = store.Claim{DeliveryID: fmt.Sprintf("d-%d", i), Attempt: 1}
	}
	return out
}

func deliverOK(context.Context, store.Claim) store.AttemptResult {
	return store.AttemptResult{Delivered: true}
}

func start(t *testing.T, st Store, sender Sender, opts Options) (cancel func(), done <-chan struct{}) {
	t.Helper()
	ctx, cancelFn := context.WithCancel(context.Background())
	d := make(chan struct{})
	go func() {
		defer close(d)
		Run(ctx, st, sender, opts)
	}()
	t.Cleanup(func() {
		cancelFn()
		select {
		case <-d:
		case <-time.After(5 * time.Second):
		}
	})
	return cancelFn, d
}

func eventually(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func waitDone(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return in time")
	}
}

func TestProcessesEveryClaimWithBoundedConcurrency(t *testing.T) {
	st := &fakeStore{queue: makeClaims(30)}
	var cur, peak atomic.Int32
	sender := fakeSender(func(context.Context, store.Claim) store.AttemptResult {
		n := cur.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(3 * time.Millisecond)
		cur.Add(-1)
		return store.AttemptResult{Delivered: true}
	})

	// A one-hour poll interval proves workers re-claim immediately while work remains.
	start(t, st, sender, Options{Concurrency: 4, Lease: time.Minute, PollInterval: time.Hour})
	eventually(t, func() bool { return st.completedCount() == 30 })

	seen := map[string]int{}
	for _, c := range st.snapshot() {
		seen[c.claim.DeliveryID]++
		if !c.res.Delivered {
			t.Errorf("delivery %s was not recorded as delivered", c.claim.DeliveryID)
		}
	}
	if len(seen) != 30 {
		t.Errorf("processed %d distinct deliveries, want 30", len(seen))
	}
	for id, n := range seen {
		if n != 1 {
			t.Errorf("delivery %s processed %d times", id, n)
		}
	}
	if p := peak.Load(); p > 4 {
		t.Errorf("peak concurrency = %d, want at most 4", p)
	}
}

func TestShutdownFinishesInFlightWithoutClaimingMore(t *testing.T) {
	st := &fakeStore{queue: makeClaims(3)}
	started := make(chan struct{}, 10)
	release := make(chan struct{})
	var sendCtxErr error
	sender := fakeSender(func(ctx context.Context, c store.Claim) store.AttemptResult {
		started <- struct{}{}
		<-release
		sendCtxErr = ctx.Err()
		return store.AttemptResult{Delivered: true}
	})

	cancel, done := start(t, st, sender, Options{Concurrency: 1, Lease: time.Minute, PollInterval: time.Hour})
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("delivery never started")
	}

	cancel()
	select {
	case <-done:
		t.Fatal("Run returned while a delivery was still in flight")
	case <-time.After(50 * time.Millisecond):
	}
	if n := st.completedCount(); n != 0 {
		t.Fatalf("%d results recorded before the delivery finished", n)
	}

	close(release)
	waitDone(t, done)

	if sendCtxErr != nil {
		t.Errorf("shutdown cancelled the in-flight delivery: %v", sendCtxErr)
	}
	got := st.snapshot()
	if len(got) != 1 {
		t.Fatalf("recorded %d results, want exactly 1", len(got))
	}
	if got[0].ctxErr != nil {
		t.Errorf("result was written with a cancelled context: %v", got[0].ctxErr)
	}
	if n := st.queueLen(); n != 2 {
		t.Errorf("%d claims left in the queue, want 2 (no new claims after shutdown)", n)
	}
}

func TestRecordingErrorsDoNotStopTheWorker(t *testing.T) {
	for name, failure := range map[string]error{
		"lease lost":    store.ErrLeaseLost,
		"database down": errors.New("database down"),
	} {
		t.Run(name, func(t *testing.T) {
			st := &fakeStore{
				queue: makeClaims(2),
				completeErr: func(c store.Claim) error {
					if c.DeliveryID == "d-0" {
						return failure
					}
					return nil
				},
			}
			start(t, st, fakeSender(deliverOK), Options{Concurrency: 1, Lease: time.Minute, PollInterval: time.Hour})
			eventually(t, func() bool { return st.completedCount() == 2 })
		})
	}
}

func TestSurvivesClaimErrors(t *testing.T) {
	st := &fakeStore{queue: makeClaims(1), claimErrs: 2}
	start(t, st, fakeSender(deliverOK), Options{Concurrency: 1, Lease: time.Minute, PollInterval: 5 * time.Millisecond})
	eventually(t, func() bool { return st.completedCount() == 1 })
}

func TestPollsWhileIdle(t *testing.T) {
	st := &fakeStore{}
	start(t, st, fakeSender(deliverOK), Options{Concurrency: 1, Lease: time.Minute, PollInterval: 5 * time.Millisecond})
	eventually(t, func() bool { return st.claimCount() >= 3 })
}
