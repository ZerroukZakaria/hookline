package config

import "testing"

func TestLoad_MetricsAddr(t *testing.T) {
	cleanEnv(t)
	t.Setenv("HOOKLINE_DATABASE_URL", "postgres://x")
	t.Setenv("HOOKLINE_METRICS_ADDR", "")

	cfg, err := Load()
	if err != nil || cfg.MetricsAddr != "" {
		t.Fatalf("default = (%q, %v), want metrics disabled", cfg.MetricsAddr, err)
	}

	t.Setenv("HOOKLINE_METRICS_ADDR", "127.0.0.1:9090")
	cfg, err = Load()
	if err != nil || cfg.MetricsAddr != "127.0.0.1:9090" {
		t.Fatalf("set = (%q, %v), want 127.0.0.1:9090", cfg.MetricsAddr, err)
	}
}
