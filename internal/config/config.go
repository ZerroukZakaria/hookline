package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	HTTPAddr            string
	DatabaseURL         string
	LogLevel            string
	MetricsAddr         string // empty disables the /metrics listener
	AllowHTTPEndpoints  bool
	AllowPrivateTargets bool

	WorkerConcurrency int
	DeliveryTimeout   time.Duration
	LeaseDuration     time.Duration
	PollInterval      time.Duration
	RetryBase         time.Duration
	RetryCap          time.Duration
	MaxAttempts       int
	BreakerThreshold  int
	BreakerPause      time.Duration
}

func Load() (Config, error) {
	cfg := Config{
		HTTPAddr:    getenv("HOOKLINE_HTTP_ADDR", ":8080"),
		DatabaseURL: os.Getenv("HOOKLINE_DATABASE_URL"),
		LogLevel:    getenv("HOOKLINE_LOG_LEVEL", "info"),
		MetricsAddr: os.Getenv("HOOKLINE_METRICS_ADDR"),
	}
	if cfg.DatabaseURL == "" {
		return Config{}, errors.New("HOOKLINE_DATABASE_URL is required")
	}

	var err error
	if cfg.AllowHTTPEndpoints, err = getBool("HOOKLINE_ALLOW_HTTP_ENDPOINTS", false); err != nil {
		return Config{}, err
	}
	if cfg.AllowPrivateTargets, err = getBool("HOOKLINE_ALLOW_PRIVATE_TARGETS", false); err != nil {
		return Config{}, err
	}
	if cfg.WorkerConcurrency, err = getInt("HOOKLINE_WORKER_CONCURRENCY", 10); err != nil {
		return Config{}, err
	}
	if cfg.DeliveryTimeout, err = getDuration("HOOKLINE_DELIVERY_TIMEOUT", 10*time.Second); err != nil {
		return Config{}, err
	}
	if cfg.LeaseDuration, err = getDuration("HOOKLINE_LEASE_DURATION", 30*time.Second); err != nil {
		return Config{}, err
	}
	// 200ms: with idle workers, delivery latency is roughly the poll interval
	// divided by the number of workers (see docs/benchmarks.md).
	if cfg.PollInterval, err = getDuration("HOOKLINE_POLL_INTERVAL", 200*time.Millisecond); err != nil {
		return Config{}, err
	}
	if cfg.RetryBase, err = getDuration("HOOKLINE_RETRY_BASE", 10*time.Second); err != nil {
		return Config{}, err
	}
	if cfg.RetryCap, err = getDuration("HOOKLINE_RETRY_CAP", time.Hour); err != nil {
		return Config{}, err
	}
	if cfg.MaxAttempts, err = getInt("HOOKLINE_MAX_ATTEMPTS", 10); err != nil {
		return Config{}, err
	}
	if cfg.BreakerThreshold, err = getInt("HOOKLINE_BREAKER_THRESHOLD", 5); err != nil {
		return Config{}, err
	}
	if cfg.BreakerPause, err = getDuration("HOOKLINE_BREAKER_PAUSE", time.Minute); err != nil {
		return Config{}, err
	}
	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) validate() error {
	switch {
	case c.WorkerConcurrency < 1:
		return errors.New("HOOKLINE_WORKER_CONCURRENCY must be at least 1")
	case c.DeliveryTimeout <= 0:
		return errors.New("HOOKLINE_DELIVERY_TIMEOUT must be positive")
	case c.PollInterval <= 0:
		return errors.New("HOOKLINE_POLL_INTERVAL must be positive")
	case c.RetryBase <= 0:
		return errors.New("HOOKLINE_RETRY_BASE must be positive")
	case c.RetryCap < c.RetryBase:
		return fmt.Errorf("HOOKLINE_RETRY_CAP (%v) must be at least HOOKLINE_RETRY_BASE (%v)", c.RetryCap, c.RetryBase)
	case c.MaxAttempts < 1:
		return errors.New("HOOKLINE_MAX_ATTEMPTS must be at least 1")
	case c.LeaseDuration < 2*c.DeliveryTimeout:
		return fmt.Errorf("HOOKLINE_LEASE_DURATION (%v) must be at least twice HOOKLINE_DELIVERY_TIMEOUT (%v)",
			c.LeaseDuration, c.DeliveryTimeout)
	case c.BreakerThreshold < 0:
		return errors.New("HOOKLINE_BREAKER_THRESHOLD must be 0 (disabled) or positive")
	case c.BreakerThreshold > 0 && c.BreakerPause <= 0:
		return errors.New("HOOKLINE_BREAKER_PAUSE must be positive when the circuit breaker is enabled")
	}
	return nil
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getBool(key string, fallback bool) (bool, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("%s must be true or false: %w", key, err)
	}
	return b, nil
}

func getInt(key string, fallback int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer: %w", key, err)
	}
	return n, nil
}

func getDuration(key string, fallback time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s must be a duration like 10s or 2m: %w", key, err)
	}
	return d, nil
}
