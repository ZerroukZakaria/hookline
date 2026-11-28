package signing

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"
)

// TestSignFormat builds the expected value from the documented formula
// independently of Sign, so it pins the wire format receivers rely on.
func TestSignFormat(t *testing.T) {
	ts := time.Unix(1700000000, 0)
	body := []byte(`{"a":1}`)
	got := Sign("whsec_test", ts, body)

	m := hmac.New(sha256.New, []byte("whsec_test"))
	m.Write([]byte(`1700000000.{"a":1}`))
	want := "v1=" + hex.EncodeToString(m.Sum(nil))

	if got != want {
		t.Errorf("Sign = %q, want %q", got, want)
	}
	t.Logf("signature for cross-checking in another language: %s", got)
}

func TestVerify(t *testing.T) {
	const secret = "whsec_test"
	ts := time.Unix(1700000000, 0)
	tsHeader := "1700000000"
	body := []byte(`{"a":1}`)
	good := Sign(secret, ts, body)

	tests := []struct {
		name     string
		secret   string
		tsHeader string
		sig      string
		body     []byte
		now      time.Time
		want     error
	}{
		{"valid", secret, tsHeader, good, body, ts, nil},
		{"valid at the edge of tolerance", secret, tsHeader, good, body, ts.Add(DefaultTolerance), nil},
		{"wrong secret", "whsec_other", tsHeader, good, body, ts, ErrInvalidSignature},
		{"tampered body", secret, tsHeader, good, []byte(`{"a":2}`), ts, ErrInvalidSignature},
		{"tampered timestamp", secret, "1700000001", good, body, ts, ErrInvalidSignature},
		{"too old", secret, tsHeader, good, body, ts.Add(DefaultTolerance + time.Second), ErrTimestampOutOfRange},
		{"from the future", secret, tsHeader, good, body, ts.Add(-DefaultTolerance - time.Second), ErrTimestampOutOfRange},
		{"malformed timestamp", secret, "abc", good, body, ts, ErrInvalidTimestamp},
		{"empty timestamp", secret, "", good, body, ts, ErrInvalidTimestamp},
		{"empty signature", secret, tsHeader, "", body, ts, ErrInvalidSignature},
		{"unknown version", secret, tsHeader, "v2=" + strings.TrimPrefix(good, "v1="), body, ts, ErrInvalidSignature},
		{"one valid among several", secret, tsHeader, "v1=deadbeef " + good, body, ts, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := Verify(tc.secret, tc.tsHeader, tc.sig, tc.body, tc.now, DefaultTolerance)
			if !errors.Is(err, tc.want) {
				t.Errorf("err = %v, want %v", err, tc.want)
			}
		})
	}
}
