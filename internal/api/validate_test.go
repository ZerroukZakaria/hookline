package api

import (
	"strings"
	"testing"
)

func TestValidateEndpointURL(t *testing.T) {
	tests := []struct {
		name      string
		url       string
		allowHTTP bool
		ok        bool
	}{
		{"https ok", "https://example.com/hook", false, true},
		{"https with port and query", "https://example.com:8443/h?x=1", false, true},
		{"http rejected by default", "http://example.com/hook", false, false},
		{"http allowed in dev", "http://localhost:9000/hook", true, true},
		{"ftp rejected even in dev", "ftp://example.com/x", true, false},
		{"no scheme", "example.com/hook", false, false},
		{"no host", "https:///hook", false, false},
		{"credentials", "https://user:pass@example.com/hook", false, false},
		{"empty", "", false, false},
		{"too long", "https://example.com/" + strings.Repeat("a", 2100), false, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateEndpointURL(tc.url, tc.allowHTTP)
			if (err == nil) != tc.ok {
				t.Errorf("validateEndpointURL(%q) err = %v, want ok=%v", tc.url, err, tc.ok)
			}
		})
	}
}

func TestValidateEventTypes(t *testing.T) {
	tests := []struct {
		name  string
		types []string
		ok    bool
	}{
		{"empty means all", nil, true},
		{"normal", []string{"order.created", "order.paid"}, true},
		{"empty string", []string{""}, false},
		{"whitespace", []string{"order created"}, false},
		{"too long", []string{strings.Repeat("a", 101)}, false},
		{"too many", make([]string, 51), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateEventTypes(tc.types); (err == nil) != tc.ok {
				t.Errorf("err = %v, want ok=%v", err, tc.ok)
			}
		})
	}
}

func TestValidateIdempotencyKey(t *testing.T) {
	tests := []struct {
		name string
		key  string
		ok   bool
	}{
		{"uuid", "3f2b8c1e-9d4a-4e0b-8f6a-1c2d3e4f5a6b", true},
		{"simple", "order-1001", true},
		{"empty", "", false},
		{"with space", "order 1001", false},
		{"non-ascii", "commande-é", false},
		{"max length", strings.Repeat("a", 255), true},
		{"too long", strings.Repeat("a", 256), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateIdempotencyKey(tc.key); (err == nil) != tc.ok {
				t.Errorf("err = %v, want ok=%v", err, tc.ok)
			}
		})
	}
}
