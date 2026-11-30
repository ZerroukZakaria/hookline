package delivery

import (
	"testing"
	"time"
)

func TestRetryDelay(t *testing.T) {
	p := RetryPolicy{Base: 10 * time.Second, Cap: time.Hour, MaxAttempts: 10}

	tests := []struct {
		attempt int
		rnd     float64
		want    time.Duration
	}{
		{1, 0, 5 * time.Second},
		{1, 1, 10 * time.Second},
		{1, 0.5, 7500 * time.Millisecond},
		{2, 1, 20 * time.Second},
		{3, 1, 40 * time.Second},
		{4, 1, 80 * time.Second},
		{7, 1, 640 * time.Second},
		{7, 0, 320 * time.Second},
		{9, 1, 2560 * time.Second},
		{10, 1, time.Hour}, // 5120s, capped
		{10, 0, 30 * time.Minute},
		{1000, 1, time.Hour},     // must not overflow
		{0, 1, 10 * time.Second}, // treated as the first attempt
		{-3, 1, 10 * time.Second},
	}
	for _, tc := range tests {
		rnd := tc.rnd
		if got := p.Delay(tc.attempt, func() float64 { return rnd }); got != tc.want {
			t.Errorf("Delay(%d, rnd=%v) = %v, want %v", tc.attempt, tc.rnd, got, tc.want)
		}
	}
}

func TestRetryDelayStaysWithinBounds(t *testing.T) {
	p := RetryPolicy{Base: 3 * time.Second, Cap: 45 * time.Second, MaxAttempts: 10}
	for attempt := 1; attempt <= 30; attempt++ {
		ceiling := p.Base
		for i := 1; i < attempt && ceiling < p.Cap; i++ {
			ceiling *= 2
		}
		if ceiling > p.Cap {
			ceiling = p.Cap
		}
		for _, r := range []float64{0, 0.25, 0.5, 0.75, 0.999999} {
			rnd := r
			got := p.Delay(attempt, func() float64 { return rnd })
			if got < ceiling/2 || got > ceiling {
				t.Errorf("attempt %d rnd %v: delay %v outside [%v, %v]", attempt, r, got, ceiling/2, ceiling)
			}
		}
	}
}

func TestRetryDelayBaseAboveCapIsClamped(t *testing.T) {
	p := RetryPolicy{Base: time.Minute, Cap: 10 * time.Second, MaxAttempts: 3}
	if got := p.Delay(1, func() float64 { return 1 }); got != 10*time.Second {
		t.Errorf("Delay = %v, want 10s", got)
	}
}

func TestExhausted(t *testing.T) {
	p := RetryPolicy{MaxAttempts: 3}
	for attempt, want := range map[int]bool{1: false, 2: false, 3: true, 4: true} {
		if got := p.Exhausted(attempt); got != want {
			t.Errorf("Exhausted(%d) = %v, want %v", attempt, got, want)
		}
	}
}
