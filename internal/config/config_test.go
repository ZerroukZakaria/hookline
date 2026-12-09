package config

import (
	"testing"
	"time"
)

var allEnvKeys = []string{
	"HOOKLINE_DATABASE_URL", "HOOKLINE_HTTP_ADDR", "HOOKLINE_LOG_LEVEL", "HOOKLINE_METRICS_ADDR",
	"HOOKLINE_ALLOW_HTTP_ENDPOINTS", "HOOKLINE_ALLOW_PRIVATE_TARGETS",
	"HOOKLINE_WORKER_CONCURRENCY", "HOOKLINE_DELIVERY_TIMEOUT", "HOOKLINE_LEASE_DURATION",
	"HOOKLINE_POLL_INTERVAL", "HOOKLINE_RETRY_BASE", "HOOKLINE_RETRY_CAP", "HOOKLINE_MAX_ATTEMPTS",
	"HOOKLINE_BREAKER_THRESHOLD", "HOOKLINE_BREAKER_PAUSE",
}

// cleanEnv blanks every Hookline variable for the duration of the test, so
// results do not depend on the developer's shell (dev.ps1 and the e2e script
// set several of them). Add new variables to allEnvKeys.
func cleanEnv(t *testing.T) {
	t.Helper()
	for _, k := range allEnvKeys {
		t.Setenv(k, "")
	}
}

func TestLoad_DefaultsAndRequired(t *testing.T) {
	cleanEnv(t)
	if _, err := Load(); err == nil {
		t.Fatal("expected error when HOOKLINE_DATABASE_URL is missing")
	}

	t.Setenv("HOOKLINE_DATABASE_URL", "postgres://x")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.HTTPAddr != ":8080" {
		t.Errorf("HTTPAddr = %q, want :8080", cfg.HTTPAddr)
	}
}

func TestLoad_AllowHTTPEndpoints(t *testing.T) {
	cleanEnv(t)
	t.Setenv("HOOKLINE_DATABASE_URL", "postgres://x")

	cfg, err := Load()
	if err != nil || cfg.AllowHTTPEndpoints {
		t.Fatalf("default = (%v, %v), want false", cfg.AllowHTTPEndpoints, err)
	}

	t.Setenv("HOOKLINE_ALLOW_HTTP_ENDPOINTS", "true")
	cfg, err = Load()
	if err != nil || !cfg.AllowHTTPEndpoints {
		t.Fatalf("true = (%v, %v), want true", cfg.AllowHTTPEndpoints, err)
	}

	t.Setenv("HOOKLINE_ALLOW_HTTP_ENDPOINTS", "maybe")
	if _, err := Load(); err == nil {
		t.Fatal("expected error for invalid boolean")
	}
}

func TestLoad_AllowPrivateTargets(t *testing.T) {
	cleanEnv(t)
	t.Setenv("HOOKLINE_DATABASE_URL", "postgres://x")

	cfg, err := Load()
	if err != nil || cfg.AllowPrivateTargets {
		t.Fatalf("default = (%v, %v), want false (SSRF protection on)", cfg.AllowPrivateTargets, err)
	}

	t.Setenv("HOOKLINE_ALLOW_PRIVATE_TARGETS", "true")
	cfg, err = Load()
	if err != nil || !cfg.AllowPrivateTargets {
		t.Fatalf("true = (%v, %v), want true", cfg.AllowPrivateTargets, err)
	}

	t.Setenv("HOOKLINE_ALLOW_PRIVATE_TARGETS", "sure")
	if _, err := Load(); err == nil {
		t.Fatal("expected error for invalid boolean")
	}
}

func TestLoad_WorkerDefaults(t *testing.T) {
	cleanEnv(t)
	t.Setenv("HOOKLINE_DATABASE_URL", "postgres://x")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.WorkerConcurrency != 10 || cfg.DeliveryTimeout != 10*time.Second ||
		cfg.LeaseDuration != 30*time.Second || cfg.PollInterval != 200*time.Millisecond ||
		cfg.RetryBase != 10*time.Second || cfg.RetryCap != time.Hour || cfg.MaxAttempts != 10 ||
		cfg.BreakerThreshold != 5 || cfg.BreakerPause != time.Minute {
		t.Errorf("unexpected defaults: %+v", cfg)
	}
}

func TestLoad_WorkerOverrides(t *testing.T) {
	cleanEnv(t)
	t.Setenv("HOOKLINE_DATABASE_URL", "postgres://x")
	t.Setenv("HOOKLINE_WORKER_CONCURRENCY", "3")
	t.Setenv("HOOKLINE_DELIVERY_TIMEOUT", "5s")
	t.Setenv("HOOKLINE_LEASE_DURATION", "1m")
	t.Setenv("HOOKLINE_POLL_INTERVAL", "250ms")
	t.Setenv("HOOKLINE_RETRY_BASE", "2s")
	t.Setenv("HOOKLINE_RETRY_CAP", "30s")
	t.Setenv("HOOKLINE_MAX_ATTEMPTS", "5")
	t.Setenv("HOOKLINE_BREAKER_THRESHOLD", "3")
	t.Setenv("HOOKLINE_BREAKER_PAUSE", "20s")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.WorkerConcurrency != 3 || cfg.DeliveryTimeout != 5*time.Second ||
		cfg.LeaseDuration != time.Minute || cfg.PollInterval != 250*time.Millisecond ||
		cfg.RetryBase != 2*time.Second || cfg.RetryCap != 30*time.Second || cfg.MaxAttempts != 5 ||
		cfg.BreakerThreshold != 3 || cfg.BreakerPause != 20*time.Second {
		t.Errorf("overrides not applied: %+v", cfg)
	}
}

func TestLoad_WorkerValidation(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		ok   bool
	}{
		{"lease exactly twice the timeout", map[string]string{"HOOKLINE_DELIVERY_TIMEOUT": "10s", "HOOKLINE_LEASE_DURATION": "20s"}, true},
		{"lease too short", map[string]string{"HOOKLINE_DELIVERY_TIMEOUT": "20s", "HOOKLINE_LEASE_DURATION": "30s"}, false},
		{"zero concurrency", map[string]string{"HOOKLINE_WORKER_CONCURRENCY": "0"}, false},
		{"non-integer concurrency", map[string]string{"HOOKLINE_WORKER_CONCURRENCY": "abc"}, false},
		{"bad duration", map[string]string{"HOOKLINE_LEASE_DURATION": "soon"}, false},
		{"zero poll interval", map[string]string{"HOOKLINE_POLL_INTERVAL": "0s"}, false},
		{"zero timeout", map[string]string{"HOOKLINE_DELIVERY_TIMEOUT": "0s"}, false},
		{"zero retry base", map[string]string{"HOOKLINE_RETRY_BASE": "0s"}, false},
		{"cap equal to base", map[string]string{"HOOKLINE_RETRY_BASE": "5s", "HOOKLINE_RETRY_CAP": "5s"}, true},
		{"cap below base", map[string]string{"HOOKLINE_RETRY_BASE": "30s", "HOOKLINE_RETRY_CAP": "10s"}, false},
		{"zero max attempts", map[string]string{"HOOKLINE_MAX_ATTEMPTS": "0"}, false},
		{"one max attempt", map[string]string{"HOOKLINE_MAX_ATTEMPTS": "1"}, true},
		{"non-integer max attempts", map[string]string{"HOOKLINE_MAX_ATTEMPTS": "many"}, false},
		{"breaker disabled", map[string]string{"HOOKLINE_BREAKER_THRESHOLD": "0"}, true},
		{"breaker disabled with zero pause", map[string]string{"HOOKLINE_BREAKER_THRESHOLD": "0", "HOOKLINE_BREAKER_PAUSE": "0s"}, true},
		{"negative breaker threshold", map[string]string{"HOOKLINE_BREAKER_THRESHOLD": "-1"}, false},
		{"breaker enabled with zero pause", map[string]string{"HOOKLINE_BREAKER_THRESHOLD": "5", "HOOKLINE_BREAKER_PAUSE": "0s"}, false},
		{"non-integer breaker threshold", map[string]string{"HOOKLINE_BREAKER_THRESHOLD": "lots"}, false},
		{"bad breaker pause", map[string]string{"HOOKLINE_BREAKER_PAUSE": "a while"}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cleanEnv(t)
			t.Setenv("HOOKLINE_DATABASE_URL", "postgres://x")
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			if _, err := Load(); (err == nil) != tc.ok {
				t.Errorf("err = %v, want ok=%v", err, tc.ok)
			}
		})
	}
}
