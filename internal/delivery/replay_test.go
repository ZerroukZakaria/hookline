package delivery

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestSendCountsAttemptsSinceReplay(t *testing.T) {
	srv, _ := capturingServer(t, 500, "")
	s := newTestSender(2 * time.Second)

	// Attempt 7 after a replay at attempt 4 is the 3rd attempt of the new budget:
	// retry in 10s * 2^2 = 40s, not a give-up (max attempts is 5).
	c := testClaim(srv.URL)
	c.Attempt, c.ReplayBase = 7, 4
	res := s.Send(context.Background(), c)
	if res.GiveUp || res.RetryIn != 40*time.Second {
		t.Errorf("attempt 7 / base 4: GiveUp=%v RetryIn=%v, want retry in 40s", res.GiveUp, res.RetryIn)
	}

	// Attempt 9 after the same replay is the 5th of the new budget: final.
	c.Attempt = 9
	res = s.Send(context.Background(), c)
	if !res.GiveUp || res.RetryIn != 0 || !strings.Contains(res.Error, "giving up after 5 attempts") {
		t.Errorf("attempt 9 / base 4: result = %+v, want a final failure after 5 attempts", res)
	}
}
