package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
	"errors"
	"flag"
	"strings"
	
	"github.com/ZerroukZakaria/hookline/internal/api"
	"github.com/ZerroukZakaria/hookline/internal/config"
	"github.com/ZerroukZakaria/hookline/internal/store"
	"github.com/ZerroukZakaria/hookline/internal/auth"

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

	switch cmd {
	case "migrate":
		n, err := st.Migrate(ctx)
		if err != nil {
			return err
		}
		logger.Info("migrations applied", "count", n)
		return nil
	case "api":
		return runAPI(ctx, logger, cfg, st)
	case "app":
		return runApp(ctx, st, os.Args[2:])
	default:
		return fmt.Errorf("unknown command %q (want: api, migrate, app)", cmd)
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