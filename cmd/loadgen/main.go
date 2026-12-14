// Command loadgen measures Hookline's ingest throughput and end-to-end delivery
// latency. It starts a tiny in-process receiver, creates endpoints that point
// at it, ingests events through the API, waits for the queue to drain and reads
// latencies from the database (delivered_at - created_at), so no client/server
// clock comparison is involved. On exit it deletes the endpoints it created.
//
// The API and the worker must allow http and private targets
// (HOOKLINE_ALLOW_HTTP_ENDPOINTS and HOOKLINE_ALLOW_PRIVATE_TARGETS), as dev.ps1 sets.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type config struct {
	apiURL    string
	apiKey    string
	dbURL     string
	events    int
	clients   int
	endpoints int
	rate      float64 // events per second; 0 = as fast as possible
	sinkAddr  string  // host:port of the in-process receiver, e.g. 127.0.0.1:9200
	timeout   time.Duration
	label     string
}

func (c config) validate() error {
	switch {
	case c.apiKey == "":
		return errors.New("-key (or HOOKLINE_LOADGEN_KEY) is required")
	case c.dbURL == "":
		return errors.New("-db (or HOOKLINE_DATABASE_URL) is required")
	case c.events < 1:
		return errors.New("-events must be at least 1")
	case c.clients < 1:
		return errors.New("-clients must be at least 1")
	case c.endpoints < 1:
		return errors.New("-endpoints must be at least 1")
	case c.rate < 0:
		return errors.New("-rate must not be negative")
	}
	return nil
}

func main() {
	if err := mainErr(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func mainErr() error {
	var cfg config
	var header bool
	flag.StringVar(&cfg.apiURL, "api", "http://localhost:8080", "Hookline API base URL")
	flag.StringVar(&cfg.apiKey, "key", os.Getenv("HOOKLINE_LOADGEN_KEY"), "API key (or HOOKLINE_LOADGEN_KEY)")
	flag.StringVar(&cfg.dbURL, "db", os.Getenv("HOOKLINE_DATABASE_URL"), "database URL (or HOOKLINE_DATABASE_URL)")
	flag.IntVar(&cfg.events, "events", 2000, "events to ingest")
	flag.IntVar(&cfg.clients, "clients", 16, "concurrent ingest clients")
	flag.IntVar(&cfg.endpoints, "endpoints", 2, "endpoints to create (deliveries = events x endpoints)")
	flag.Float64Var(&cfg.rate, "rate", 0, "ingest rate limit in events/s (0 = unlimited)")
	flag.StringVar(&cfg.sinkAddr, "sink", "127.0.0.1:9200", "host:port for the in-process receiver")
	flag.DurationVar(&cfg.timeout, "timeout", 3*time.Minute, "how long to wait for all deliveries to finish")
	flag.StringVar(&cfg.label, "label", "run", "label for the result row")
	flag.BoolVar(&header, "header", false, "print the markdown table header and exit")
	flag.Parse()

	if header {
		fmt.Println(markdownHeader)
		return nil
	}
	if err := cfg.validate(); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return run(ctx, cfg)
}

func run(ctx context.Context, cfg config) error {
	pool, err := pgxpool.New(ctx, cfg.dbURL)
	if err != nil {
		return fmt.Errorf("connect to the database: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("ping the database: %w", err)
	}

	snk := &sink{}
	ln, err := net.Listen("tcp", cfg.sinkAddr)
	if err != nil {
		return fmt.Errorf("start the receiver on %s: %w", cfg.sinkAddr, err)
	}
	srv := &http.Server{Handler: snk, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()

	api := newAPIClient(cfg.apiURL, cfg.apiKey, cfg.clients)
	ids := make([]string, 0, cfg.endpoints)
	// Runs on every exit path (success, error, Ctrl+C) and reads ids as it
	// stands then, so endpoints created before a failure are removed too.
	defer func() { removeEndpoints(api, ids) }()

	for i := 0; i < cfg.endpoints; i++ {
		id, err := api.createEndpoint(ctx, fmt.Sprintf("http://%s/hook/%d", cfg.sinkAddr, i))
		if err != nil {
			return err
		}
		ids = append(ids, id)
	}

	mode := "as fast as possible"
	if cfg.rate > 0 {
		mode = fmt.Sprintf("at %.0f events/s", cfg.rate)
	}
	fmt.Printf("ingesting %d events (%d deliveries) with %d clients, %s...\n",
		cfg.events, cfg.events*cfg.endpoints, cfg.clients, mode)
	runID := fmt.Sprintf("%d", time.Now().UnixNano())
	ing := ingest(ctx, api, cfg.events, cfg.clients, cfg.rate, runID)
	if ing.Sent == 0 {
		return errors.New("no events were accepted; check the API URL and key")
	}

	want := int64(ing.Sent) * int64(cfg.endpoints)
	counts, err := waitForDrain(ctx, pool, ids, want, cfg.timeout)
	if err != nil {
		return err
	}
	stats, err := queryStats(ctx, pool, ids)
	if err != nil {
		return err
	}
	stats.Dead = counts.Dead

	rep := report{
		Label: cfg.label, Endpoints: cfg.endpoints, Ingest: ing,
		Deliveries: stats, SinkRequests: snk.count.Load(),
	}
	printReport(rep)
	if w := sinkWarning(rep); w != "" {
		fmt.Println(w)
	}
	if ing.Failed > 0 {
		return fmt.Errorf("%d events failed to ingest", ing.Failed)
	}
	return nil
}

// ---- receiver ----

// sink acknowledges every POST immediately and counts them. It does not verify
// signatures: the benchmark measures Hookline, not the receiver.
type sink struct{ count atomic.Int64 }

func (s *sink) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	_, _ = io.Copy(io.Discard, r.Body)
	s.count.Add(1)
	w.WriteHeader(http.StatusOK)
}

// ---- API client ----

type apiClient struct {
	hc   *http.Client
	base string
	key  string
}

func newAPIClient(base, key string, conns int) *apiClient {
	tr := &http.Transport{
		MaxIdleConns:        conns * 2,
		MaxIdleConnsPerHost: conns * 2,
		IdleConnTimeout:     30 * time.Second,
	}
	return &apiClient{
		hc:   &http.Client{Transport: tr, Timeout: 30 * time.Second},
		base: strings.TrimRight(base, "/"),
		key:  key,
	}
}

func (a *apiClient) post(ctx context.Context, path, idemKey string, body []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.base+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+a.key)
	req.Header.Set("Content-Type", "application/json")
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	resp, err := a.hc.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode, b, err
}

func (a *apiClient) createEndpoint(ctx context.Context, url string) (string, error) {
	body, _ := json.Marshal(map[string]string{"url": url})
	status, resp, err := a.post(ctx, "/v1/endpoints", "", body)
	if err != nil {
		return "", fmt.Errorf("create endpoint: %w", err)
	}
	if status != http.StatusCreated {
		return "", fmt.Errorf("create endpoint: HTTP %d: %s", status, strings.TrimSpace(string(resp)))
	}
	var out struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(resp, &out); err != nil || out.ID == "" {
		return "", fmt.Errorf("create endpoint: unexpected response %q", resp)
	}
	return out.ID, nil
}

// deleteEndpoint removes an endpoint and, with it, its delivery history.
func (a *apiClient) deleteEndpoint(ctx context.Context, id string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, a.base+"/v1/endpoints/"+id, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+a.key)
	resp, err := a.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return nil
}

// removeEndpoints deletes the endpoints this run created. It uses its own
// context so it still works after Ctrl+C, and stays silent on success so the
// result output is unchanged.
func removeEndpoints(a *apiClient, ids []string) {
	if len(ids) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for _, id := range ids {
		if err := a.deleteEndpoint(ctx, id); err != nil {
			fmt.Printf("warning: could not delete endpoint %s: %v\n", id, err)
		}
	}
}

// ---- ingest ----

type ingestResult struct {
	Sent      int
	Failed    int
	Elapsed   time.Duration
	Latencies []time.Duration // successful requests, sorted ascending
}

func eventBody(i int) []byte {
	return []byte(fmt.Sprintf(`{"type":"order.created","payload":{"n":%d,"customer":"load-test","items":[1,2,3]}}`, i))
}

// dueOffset is when event i should be sent, relative to the start, at the given rate.
func dueOffset(i int, rate float64) time.Duration {
	return time.Duration(float64(i) / rate * float64(time.Second))
}

func ingest(ctx context.Context, a *apiClient, events, clients int, rate float64, runID string) ingestResult {
	jobs := make(chan int)
	start := time.Now()
	go func() {
		defer close(jobs)
		for i := 0; i < events; i++ {
			if rate > 0 {
				if d := time.Until(start.Add(dueOffset(i, rate))); d > 0 {
					select {
					case <-time.After(d):
					case <-ctx.Done():
						return
					}
				}
			}
			select {
			case jobs <- i:
			case <-ctx.Done():
				return
			}
		}
	}()

	var mu sync.Mutex
	var res ingestResult
	var wg sync.WaitGroup
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var lat []time.Duration
			sent, failed := 0, 0
			for i := range jobs {
				t0 := time.Now()
				status, _, err := a.post(ctx, "/v1/events", fmt.Sprintf("load-%s-%d", runID, i), eventBody(i))
				d := time.Since(t0)
				if err != nil || status != http.StatusCreated {
					failed++
					continue
				}
				sent++
				lat = append(lat, d)
			}
			mu.Lock()
			res.Sent += sent
			res.Failed += failed
			res.Latencies = append(res.Latencies, lat...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	res.Elapsed = time.Since(start)
	sort.Slice(res.Latencies, func(i, j int) bool { return res.Latencies[i] < res.Latencies[j] })
	return res
}

// percentile returns the nearest-rank percentile (p in [0,1]) of an ascending slice.
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	if p <= 0 {
		return sorted[0]
	}
	if p >= 1 {
		return sorted[len(sorted)-1]
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	return sorted[idx]
}

// ---- database ----

type deliveryCounts struct{ Delivered, Pending, Dead int64 }

func countDeliveries(ctx context.Context, pool *pgxpool.Pool, endpointIDs []string) (deliveryCounts, error) {
	var c deliveryCounts
	err := pool.QueryRow(ctx,
		`SELECT count(*) FILTER (WHERE state = 'delivered'),
		        count(*) FILTER (WHERE state = 'pending'),
		        count(*) FILTER (WHERE state = 'dead')
		   FROM deliveries WHERE endpoint_id::text = ANY($1)`, endpointIDs).
		Scan(&c.Delivered, &c.Pending, &c.Dead)
	if err != nil {
		return c, fmt.Errorf("count deliveries: %w", err)
	}
	return c, nil
}

func waitForDrain(ctx context.Context, pool *pgxpool.Pool, ids []string, want int64, timeout time.Duration) (deliveryCounts, error) {
	deadline := time.Now().Add(timeout)
	var lastReport time.Time
	for {
		c, err := countDeliveries(ctx, pool, ids)
		if err != nil {
			return c, err
		}
		if c.Delivered+c.Dead >= want {
			return c, nil
		}
		if time.Since(lastReport) >= 5*time.Second {
			fmt.Printf("  waiting: %d of %d deliveries done, %d pending\n", c.Delivered+c.Dead, want, c.Pending)
			lastReport = time.Now()
		}
		if time.Now().After(deadline) {
			return c, fmt.Errorf("timed out after %v with %d of %d deliveries done (are workers running?)",
				timeout, c.Delivered+c.Dead, want)
		}
		select {
		case <-ctx.Done():
			return c, ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}

type deliveryStats struct {
	Delivered, Dead    int64
	P50, P95, P99, Max float64 // end-to-end latency in seconds
	TotalSpan          float64 // first delivery created -> last delivered, seconds
	DrainSpan          float64 // first delivered -> last delivered, seconds
}

// Latency is delivered_at - created_at of each delivery, both set by the
// database clock, so worker clocks and clock skew do not matter.
const statsSQL = `
SELECT count(*),
       COALESCE(percentile_cont(0.50) WITHIN GROUP (ORDER BY lat), 0),
       COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY lat), 0),
       COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY lat), 0),
       COALESCE(max(lat), 0),
       COALESCE(EXTRACT(EPOCH FROM (max(delivered_at) - min(created_at)))::float8, 0),
       COALESCE(EXTRACT(EPOCH FROM (max(delivered_at) - min(delivered_at)))::float8, 0)
  FROM (SELECT EXTRACT(EPOCH FROM (delivered_at - created_at))::float8 AS lat, created_at, delivered_at
          FROM deliveries
         WHERE state = 'delivered' AND endpoint_id::text = ANY($1)) x`

func queryStats(ctx context.Context, pool *pgxpool.Pool, ids []string) (deliveryStats, error) {
	var s deliveryStats
	err := pool.QueryRow(ctx, statsSQL, ids).
		Scan(&s.Delivered, &s.P50, &s.P95, &s.P99, &s.Max, &s.TotalSpan, &s.DrainSpan)
	if err != nil {
		return s, fmt.Errorf("query delivery stats: %w", err)
	}
	return s, nil
}

// ---- reporting ----

type report struct {
	Label        string
	Endpoints    int
	Ingest       ingestResult
	Deliveries   deliveryStats
	SinkRequests int64
}

func (r report) ingestRate() float64 {
	if r.Ingest.Elapsed <= 0 {
		return 0
	}
	return float64(r.Ingest.Sent) / r.Ingest.Elapsed.Seconds()
}

func (r report) deliveryRate() float64 {
	if r.Deliveries.DrainSpan <= 0 {
		return 0
	}
	return float64(r.Deliveries.Delivered) / r.Deliveries.DrainSpan
}

func (r report) ingestPercentiles() (p50, p95, p99 time.Duration) {
	l := r.Ingest.Latencies
	return percentile(l, 0.50), percentile(l, 0.95), percentile(l, 0.99)
}

// sinkWarning returns a message when the receiver saw a different number of
// requests than there were finished deliveries (delivered + dead), which means
// retries happened or requests were lost; empty when the numbers agree.
func sinkWarning(r report) string {
	done := r.Deliveries.Delivered + r.Deliveries.Dead
	if r.SinkRequests == done {
		return ""
	}
	return fmt.Sprintf("warning: the receiver saw %d requests but %d deliveries finished (delivered + dead); check for retries or lost requests before trusting these numbers",
		r.SinkRequests, done)
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

const markdownHeader = "| run | events | endpoints | ingest ev/s | ingest p50 / p95 / p99 (ms) | delivered | deliveries/s | e2e latency p50 / p95 / p99 (s) | dead |\n" +
	"|---|---|---|---|---|---|---|---|---|"

func markdownRow(r report) string {
	p50, p95, p99 := r.ingestPercentiles()
	d := r.Deliveries
	return fmt.Sprintf("| %s | %d | %d | %.0f | %.1f / %.1f / %.1f | %d | %.0f | %.3f / %.3f / %.3f | %d |",
		r.Label, r.Ingest.Sent, r.Endpoints, r.ingestRate(), ms(p50), ms(p95), ms(p99),
		d.Delivered, r.deliveryRate(), d.P50, d.P95, d.P99, d.Dead)
}

func printReport(r report) {
	p50, p95, p99 := r.ingestPercentiles()
	d := r.Deliveries
	fmt.Printf("ingest:     %d events in %.2fs = %.0f events/s (%d failed); latency p50 %.1f ms, p95 %.1f ms, p99 %.1f ms\n",
		r.Ingest.Sent, r.Ingest.Elapsed.Seconds(), r.ingestRate(), r.Ingest.Failed, ms(p50), ms(p95), ms(p99))
	fmt.Printf("deliveries: %d delivered, %d dead; the receiver saw %d requests\n", d.Delivered, d.Dead, r.SinkRequests)
	fmt.Printf("throughput: %.0f deliveries/s sustained (first to last delivery %.2fs; first created to last delivered %.2fs)\n",
		r.deliveryRate(), d.DrainSpan, d.TotalSpan)
	fmt.Printf("e2e:        p50 %.3f s, p95 %.3f s, p99 %.3f s, max %.3f s (delivered_at - created_at)\n", d.P50, d.P95, d.P99, d.Max)
	fmt.Println(markdownRow(r))
}
