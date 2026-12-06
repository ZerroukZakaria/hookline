package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/api"
	"github.com/ZerroukZakaria/hookline/internal/auth"
	"github.com/ZerroukZakaria/hookline/internal/config"
	"github.com/ZerroukZakaria/hookline/internal/delivery"
	"github.com/ZerroukZakaria/hookline/internal/metrics"
	"github.com/ZerroukZakaria/hookline/internal/store"
	"github.com/ZerroukZakaria/hookline/internal/worker"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run() error {
	cmd := "api"
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}

	cfg, err := config.Load()
	if err != nil {
		return err
	}

	var level slog.Level
	if err := level.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
		return fmt.Errorf("invalid log level %q: %w", cfg.LogLevel, err)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st, err := store.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer st.Close()
	st.Breaker = store.BreakerSettings{Threshold: cfg.BreakerThreshold, Pause: cfg.BreakerPause}

	switch cmd {
	case "migrate":
		n, err := st.Migrate(ctx)
		if err != nil {
			return err
		}
		logger.Info("migrations applied", "count", n)
		return nil
	case "api":
		startMetrics(ctx, logger, cfg, st)
		return runAPI(ctx, logger, cfg, st)
	case "worker":
		runWorker(ctx, logger, cfg, st, startMetrics(ctx, logger, cfg, st))
		return nil
	case "all":
		m := startMetrics(ctx, logger, cfg, st)
		wctx, cancel := context.WithCancel(ctx)
		defer cancel()
		workerDone := make(chan struct{})
		go func() {
			defer close(workerDone)
			runWorker(wctx, logger, cfg, st, m)
		}()
		err := runAPI(wctx, logger, cfg, st)
		cancel()
		<-workerDone
		return err
	case "app":
		return runApp(ctx, st, os.Args[2:])
	default:
		return fmt.Errorf("unknown command %q (want: api, worker, all, migrate, app)", cmd)
	}
}

func runAPI(ctx context.Context, logger *slog.Logger, cfg config.Config, st *store.Store) error {
	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           api.NewHandler(st, api.Options{Logger: logger, AllowHTTPEndpoints: cfg.AllowHTTPEndpoints}),
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("listening", "addr", cfg.HTTPAddr)
		errCh <- srv.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}

	logger.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}

// startMetrics serves /metrics on cfg.MetricsAddr until ctx is cancelled. It
// returns the Metrics to hand to the worker, or nil when metrics are disabled.
// The listener is separate from the API port and has no authentication, so it
// should only be bound to a loopback or otherwise private address.
func startMetrics(ctx context.Context, logger *slog.Logger, cfg config.Config, st *store.Store) *metrics.Metrics {
	if cfg.MetricsAddr == "" {
		return nil
	}
	m := metrics.New(st)
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", m.Handler())
	srv := &http.Server{Addr: cfg.MetricsAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	go func() {
		logger.Info("metrics listening", "addr", cfg.MetricsAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics server failed", "error", err)
		}
	}()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	return m
}

func runWorker(ctx context.Context, logger *slog.Logger, cfg config.Config, st *store.Store, m *metrics.Metrics) {
	policy := delivery.RetryPolicy{
		Base:        cfg.RetryBase,
		Cap:         cfg.RetryCap,
		MaxAttempts: cfg.MaxAttempts,
	}
	sender := delivery.New(cfg.DeliveryTimeout, policy, cfg.AllowPrivateTargets)
	logger.Info("worker started",
		"concurrency", cfg.WorkerConcurrency, "timeout", cfg.DeliveryTimeout.String(),
		"lease", cfg.LeaseDuration.String(), "poll_interval", cfg.PollInterval.String(),
		"retry_base", cfg.RetryBase.String(), "retry_cap", cfg.RetryCap.String(),
		"max_attempts", cfg.MaxAttempts, "allow_private_targets", cfg.AllowPrivateTargets,
		"breaker_threshold", cfg.BreakerThreshold, "breaker_pause", cfg.BreakerPause.String(),
		"metrics_addr", cfg.MetricsAddr)
	if cfg.AllowPrivateTargets {
		logger.Warn("SSRF protection is disabled: deliveries may reach private and loopback addresses (development only)")
	}

	opts := worker.Options{
		Concurrency:  cfg.WorkerConcurrency,
		Lease:        cfg.LeaseDuration,
		PollInterval: cfg.PollInterval,
		Logger:       logger,
	}
	// Assign only when non-nil: a nil *Metrics inside the interface would not be a nil Recorder.
	if m != nil {
		opts.Recorder = m
	}
	worker.Run(ctx, st, sender, opts)
	logger.Info("worker stopped")
}

func runApp(ctx context.Context, st *store.Store, args []string) error {
	if len(args) == 0 || args[0] != "create" {
		return errors.New("usage: hookline app create --name <name>")
	}
	fs := flag.NewFlagSet("app create", flag.ContinueOnError)
	name := fs.String("name", "", "application name")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if strings.TrimSpace(*name) == "" {
		return errors.New("--name is required")
	}

	key, err := auth.NewKey()
	if err != nil {
		return err
	}
	id, err := st.CreateApplication(ctx, strings.TrimSpace(*name), key.Hash, key.Prefix)
	if err != nil {
		return err
	}
	// Plain stdout, not the logger: secrets must never end up in log files.
	fmt.Printf("application %s created\nAPI key (shown once, store it now): %s\n", id, key.Raw)
	return nil
}
