package store

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestSanitizeText(t *testing.T) {
	tests := []struct {
		name string
		in   string
		max  int
		want string
	}{
		{"plain", "hello", 100, "hello"},
		{"nul bytes removed", "a\x00b", 100, "ab"},
		{"invalid utf8 replaced", "a\xff\xfeb", 100, "a\uFFFDb"},
		{"truncated", "abcdef", 3, "abc"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := sanitizeText(tc.in, tc.max); got != tc.want {
				t.Errorf("sanitizeText(%q, %d) = %q, want %q", tc.in, tc.max, got, tc.want)
			}
		})
	}

	t.Run("never cuts a multi-byte character in half", func(t *testing.T) {
		got := sanitizeText(strings.Repeat("é", 10), 5) // each é is 2 bytes
		if !utf8.ValidString(got) || len(got) > 5 {
			t.Errorf("got %q (%d bytes), want valid UTF-8 of at most 5 bytes", got, len(got))
		}
	})
}
