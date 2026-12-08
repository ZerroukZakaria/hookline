// Command receiver is a webhook receiver for development, demos and chaos tests.
// It verifies Hookline signatures and can be told to fail or respond slowly.
// GET /stats reports what it has received.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/signing"
)

type options struct {
	secret    string
	failRate  float64       // probability that a verified request gets a 500
	failFirst int64         // the first N verified requests always get a 500
	delay     time.Duration // pause before responding
	rand      func() float64
}

type receiver struct {
	opts     options
	log      *slog.Logger
	verified atomic.Int64
	mu       sync.Mutex
	seen     map[string]int // verified requests per event id
	acked    map[string]int // 2xx responses per event id
}

func newHandler(o options, log *slog.Logger) http.Handler {
	if o.rand == nil {
		o.rand = rand.Float64
	}
	rc := &receiver{opts: o, log: log, seen: map[string]int{}, acked: map[string]int{}}
	return http.HandlerFunc(rc.handle)
}

// statsResponse is the body of GET /stats.
type statsResponse struct {
	Requests      int64    `json:"requests"`        // verified requests, including ones answered with 500
	UniqueEvents  int      `json:"unique_events"`   // distinct event ids among them
	AckedEvents   int      `json:"acked_events"`    // distinct event ids answered with 2xx
	DuplicateAcks int      `json:"duplicate_acks"`  // 2xx responses beyond the first for the same event id
	AckedEventIDs []string `json:"acked_event_ids"` // sorted
}

func (rc *receiver) stats(w http.ResponseWriter) {
	rc.mu.Lock()
	s := statsResponse{
		Requests:      rc.verified.Load(),
		UniqueEvents:  len(rc.seen),
		AckedEvents:   len(rc.acked),
		AckedEventIDs: make([]string, 0, len(rc.acked)),
	}
	for id, n := range rc.acked {
		s.AckedEventIDs = append(s.AckedEventIDs, id)
		s.DuplicateAcks += n - 1
	}
	rc.mu.Unlock()

	sort.Strings(s.AckedEventIDs)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s)
}

func (rc *receiver) handle(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/stats" {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		rc.stats(w)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		http.Error(w, "could not read body", http.StatusBadRequest)
		return
	}

	err = signing.Verify(rc.opts.secret,
		r.Header.Get(signing.HeaderTimestamp), r.Header.Get(signing.HeaderSignature),
		body, time.Now(), signing.DefaultTolerance)
	if err != nil {
		rc.log.Warn("rejected", "reason", err.Error())
		http.Error(w, "invalid signature", http.StatusUnauthorized)
		return
	}

	id := r.Header.Get(signing.HeaderEventID)
	rc.mu.Lock()
	rc.seen[id]++
	times := rc.seen[id]
	rc.mu.Unlock()
	n := rc.verified.Add(1)
	rc.log.Info("received", "event_id", id, "type", r.Header.Get(signing.HeaderEventType),
		"request_number", n, "duplicate", times > 1)

	if rc.opts.delay > 0 {
		select {
		case <-time.After(rc.opts.delay):
		case <-r.Context().Done():
			return
		}
	}

	if n <= rc.opts.failFirst || (rc.opts.failRate > 0 && rc.opts.rand() < rc.opts.failRate) {
		rc.log.Info("responding 500", "event_id", id)
		http.Error(w, "simulated failure", http.StatusInternalServerError)
		return
	}

	rc.mu.Lock()
	rc.acked[id]++
	rc.mu.Unlock()
	_, _ = w.Write([]byte("ok"))
}

func main() {
	addr := flag.String("addr", "127.0.0.1:9000", "listen address")
	secret := flag.String("secret", os.Getenv("HOOKLINE_RECEIVER_SECRET"), "endpoint signing secret (or HOOKLINE_RECEIVER_SECRET)")
	failRate := flag.Float64("fail-rate", 0, "probability (0-1) that a verified request gets a 500")
	failFirst := flag.Int64("fail-first", 0, "the first N verified requests get a 500")
	delay := flag.Duration("delay", 0, "pause before responding, e.g. 2s")
	flag.Parse()

	if *secret == "" {
		fmt.Fprintln(os.Stderr, "error: -secret is required")
		os.Exit(2)
	}
	if *failRate < 0 || *failRate > 1 {
		fmt.Fprintln(os.Stderr, "error: -fail-rate must be between 0 and 1")
		os.Exit(2)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	srv := &http.Server{
		Addr: *addr,
		Handler: newHandler(options{
			secret: *secret, failRate: *failRate, failFirst: *failFirst, delay: *delay,
		}, logger),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	logger.Info("receiver listening", "addr", *addr, "fail_rate", *failRate,
		"fail_first", *failFirst, "delay", delay.String())
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
