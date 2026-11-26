package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
)

type Config struct {
	HTTPAddr           string
	DatabaseURL        string
	LogLevel           string
	AllowHTTPEndpoints bool
}

func Load() (Config, error) {
	cfg := Config{
		HTTPAddr:    getenv("HOOKLINE_HTTP_ADDR", ":8080"),
		DatabaseURL: os.Getenv("HOOKLINE_DATABASE_URL"),
		LogLevel:    getenv("HOOKLINE_LOG_LEVEL", "info"),
	}

	if cfg.DatabaseURL == "" {
		return Config{}, errors.New("HOOKLINE_DATABASE_URL is required")
	}

	if v := os.Getenv("HOOKLINE_ALLOW_HTTP_ENDPOINTS"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return Config{}, fmt.Errorf("HOOKLINE_ALLOW_HTTP_ENDPOINTS must be true or false: %w", err)
		}
		cfg.AllowHTTPEndpoints = b
	}
	return cfg, nil
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}