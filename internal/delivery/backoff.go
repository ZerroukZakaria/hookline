package delivery

import "time"

// RetryPolicy controls how failed deliveries are retried.
type RetryPolicy struct {
	Base        time.Duration // delay ceiling after the first failed attempt
	Cap         time.Duration // upper bound for any delay
	MaxAttempts int           // a failure of this attempt number is final
}

// Delay returns how long to wait after the given attempt (1-based) failed:
// a random value between d/2 and d, where d = min(Cap, Base * 2^(attempt-1)).
// rnd must return values in [0, 1).
func (p RetryPolicy) Delay(attempt int, rnd func() float64) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := p.Base
	for i := 1; i < attempt; i++ {
		if d >= p.Cap/2 {
			d = p.Cap
			break
		}
		d *= 2
	}
	if d > p.Cap {
		d = p.Cap
	}
	half := d / 2
	return half + time.Duration(rnd()*float64(d-half))
}

// Exhausted reports whether a failure of the given attempt (1-based) is final.
func (p RetryPolicy) Exhausted(attempt int) bool {
	return attempt >= p.MaxAttempts
}
