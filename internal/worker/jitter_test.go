package worker

import (
	"context"
	"testing"
	"time"
)

func TestJittered(t *testing.T) {
	const d = 200 * time.Millisecond
	tests := []struct {
		name string
		d    time.Duration
		rnd  float64
		want time.Duration
	}{
		{"lowest roll gives half the interval", d, 0, 100 * time.Millisecond},
		{"middle roll gives the interval", d, 0.5, 200 * time.Millisecond},
		{"highest roll stays below one and a half intervals", d, 0.999999, 299999800 * time.Nanosecond},
		{"zero stays zero", 0, 0.7, 0},
		{"negative stays unchanged", -time.Second, 0.7, -time.Second},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := jittered(tc.d, func() float64 { return tc.rnd })
			if got != tc.want {
				t.Errorf("jittered(%v, %v) = %v, want %v", tc.d, tc.rnd, got, tc.want)
			}
		})
	}
}

func TestJitteredAveragesTheInterval(t *testing.T) {
	const d = time.Second
	var sum time.Duration
	const n = 1000
	for i := 0; i < n; i++ {
		r := (float64(i) + 0.5) / n // evenly spread over [0, 1)
		sum += jittered(d, func() float64 { return r })
	}
	if avg := sum / n; avg < 990*time.Millisecond || avg > 1010*time.Millisecond {
		t.Errorf("average = %v, want about %v", avg, d)
	}
}

func TestSleepAppliesTheJitter(t *testing.T) {
	// With a roll near 1 the pause is about 1.5x the interval, so it can never be shorter than ~60ms.
	r := &runner{opts: Options{PollInterval: 40 * time.Millisecond}, rnd: func() float64 { return 0.9999 }}
	start := time.Now()
	r.sleep(context.Background())
	if elapsed := time.Since(start); elapsed < 55*time.Millisecond {
		t.Errorf("slept %v, want at least 55ms (the jittered pause is about 60ms)", elapsed)
	}
}

func TestSleepStopsWhenTheContextIsCancelled(t *testing.T) {
	r := &runner{opts: Options{PollInterval: time.Hour}, rnd: func() float64 { return 0.5 }}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan struct{})
	go func() {
		r.sleep(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("sleep did not return after the context was cancelled")
	}
}
