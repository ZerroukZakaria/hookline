package store_test

import (
	"context"
	"testing"
	"time"
)

func TestEndpointShowsBreakerState(t *testing.T) {
	f := newClaimFixture(t)
	ctx := context.Background()

	ep, err := f.st.GetEndpoint(ctx, f.appID, f.endpointID)
	if err != nil {
		t.Fatal(err)
	}
	if ep.ConsecutiveFailures != 0 || ep.PausedUntil != nil {
		t.Fatalf("fresh endpoint = %+v, want no failures and no pause", ep)
	}

	f.exec(t, `UPDATE endpoints SET consecutive_failures = 5, paused_until = now() + interval '1 hour' WHERE id = $1`, f.endpointID)

	ep, err = f.st.GetEndpoint(ctx, f.appID, f.endpointID)
	if err != nil {
		t.Fatal(err)
	}
	if ep.ConsecutiveFailures != 5 || ep.PausedUntil == nil || !ep.PausedUntil.After(time.Now()) {
		t.Errorf("open circuit: %+v, want 5 failures and a future pause", ep)
	}

	list, err := f.st.ListEndpoints(ctx, f.appID)
	if err != nil || len(list) != 1 || list[0].ConsecutiveFailures != 5 || list[0].PausedUntil == nil {
		t.Errorf("list = (%+v, %v), want the open circuit to show", list, err)
	}

	f.exec(t, `UPDATE endpoints SET paused_until = now() - interval '1 second' WHERE id = $1`, f.endpointID)

	ep, err = f.st.GetEndpoint(ctx, f.appID, f.endpointID)
	if err != nil {
		t.Fatal(err)
	}
	if ep.ConsecutiveFailures != 5 || ep.PausedUntil != nil {
		t.Errorf("expired pause: %+v, want the count kept and the pause hidden", ep)
	}
}
