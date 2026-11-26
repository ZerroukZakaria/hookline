package config

import "testing"

func TestLoad_DefaultsAndRequired(t *testing.T) {
	t.Setenv("HOOKLINE_DATABASE_URL", "")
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
	t.Setenv("HOOKLINE_DATABASE_URL", "postgres://x")

	t.Setenv("HOOKLINE_ALLOW_HTTP_ENDPOINTS", "")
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
