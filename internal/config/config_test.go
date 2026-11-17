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
