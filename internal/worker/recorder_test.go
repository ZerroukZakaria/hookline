package worker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

type recordedAttempt struct {
	res store.AttemptResult
	err error
}

type fakeRecorder struct {
	mu            sync.Mutex
	attempts      []recordedAttempt
	claimFailures int
}

func (f *fakeRecorder) AttemptFinished(res store.AttemptResult, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts = append(f.attempts, recordedAttempt{res, err})
}

func (f *fakeRecorder) ClaimFailed() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.claimFailures++
}

func (f *fakeRecorder) snapshot() ([]recordedAttempt, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]recordedAttempt(nil), f.attempts...), f.claimFailures
}

func TestRecorderSeesEveryAttemptAndItsRecordingError(t *testing.T) {
	st := &fakeStore{
		queue: makeClaims(3),
		completeErr: func(c store.Claim) error {
			switch c.DeliveryID {
			case "d-0":
				return store.ErrLeaseLost
			case "d-1":
				return errors.New("database down")
			}
			return nil
		},
	}
	rec := &fakeRecorder{}
	sender := fakeSender(func(_ context.Context, c store.Claim) store.AttemptResult {
		return store.AttemptResult{Delivered: c.DeliveryID != "d-2", Duration: 5 * time.Millisecond}
	})

	// One worker, so deliveries are processed in queue order: d-0, d-1, d-2.
	start(t, st, sender, Options{Concurrency: 1, Lease: time.Minute, PollInterval: time.Hour, Recorder: rec})
	eventually(t, func() bool { a, _ := rec.snapshot(); return len(a) == 3 })

	got, claimFailures := rec.snapshot()
	if claimFailures != 0 {
		t.Errorf("claim failures = %d, want 0", claimFailures)
	}
	if !errors.Is(got[0].err, store.ErrLeaseLost) || !got[0].res.Delivered {
		t.Errorf("attempt 1 = %+v, want a delivered result whose recording lost its lease", got[0])
	}
	if got[1].err == nil || errors.Is(got[1].err, store.ErrLeaseLost) {
		t.Errorf("attempt 2 error = %v, want the database error", got[1].err)
	}
	if got[2].err != nil || got[2].res.Delivered {
		t.Errorf("attempt 3 = %+v, want a failed result recorded without error", got[2])
	}
	if got[0].res.Duration != 5*time.Millisecond {
		t.Errorf("the result's duration was not passed through: %v", got[0].res.Duration)
	}
}

func TestRecorderSeesClaimFailures(t *testing.T) {
	st := &fakeStore{queue: makeClaims(1), claimErrs: 2}
	rec := &fakeRecorder{}

	start(t, st, fakeSender(deliverOK), Options{
		Concurrency: 1, Lease: time.Minute, PollInterval: 5 * time.Millisecond, Recorder: rec,
	})
	eventually(t, func() bool { a, _ := rec.snapshot(); return len(a) == 1 })

	_, claimFailures := rec.snapshot()
	if claimFailures != 2 {
		t.Errorf("claim failures = %d, want 2", claimFailures)
	}
}
