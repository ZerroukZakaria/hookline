package auth

import (
	"bytes"
	"strings"
	"testing"
)

func TestNewKey(t *testing.T) {
	a, err := NewKey()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := NewKey()

	if !strings.HasPrefix(a.Raw, "hl_") {
		t.Errorf("key %q missing hl_ prefix", a.Raw)
	}
	if a.Raw == b.Raw {
		t.Error("two generated keys are identical")
	}
	if a.Prefix != a.Raw[:8] {
		t.Errorf("prefix = %q, want %q", a.Prefix, a.Raw[:8])
	}
	if !bytes.Equal(a.Hash, Hash(a.Raw)) {
		t.Error("stored hash does not match hash of raw key")
	}
}

func TestParseBearer(t *testing.T) {
	tests := []struct {
		header string
		want   string
		ok     bool
	}{
		{"Bearer abc", "abc", true},
		{"bearer abc", "abc", true},
		{"Bearer ", "", false},
		{"Basic abc", "", false},
		{"", "", false},
	}
	for _, tc := range tests {
		got, ok := ParseBearer(tc.header)
		if got != tc.want || ok != tc.ok {
			t.Errorf("ParseBearer(%q) = (%q, %v), want (%q, %v)", tc.header, got, ok, tc.want, tc.ok)
		}
	}
}

func TestNewSecret(t *testing.T) {
	a, err := NewSecret()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := NewSecret()
	if !strings.HasPrefix(a, "whsec_") {
		t.Errorf("secret %q missing whsec_ prefix", a)
	}
	if a == b {
		t.Error("two generated secrets are identical")
	}
}
