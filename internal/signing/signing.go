// Package signing implements Hookline's webhook signature scheme.
//
//	Hookline-Timestamp: <unix seconds>
//	Hookline-Signature: v1=<hex HMAC-SHA256(secret, "<timestamp>.<body>")>
package signing

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
)

const (
	HeaderEventID   = "Hookline-Event-Id"
	HeaderEventType = "Hookline-Event-Type"
	HeaderTimestamp = "Hookline-Timestamp"
	HeaderSignature = "Hookline-Signature"

	// DefaultTolerance is how far a timestamp may be from the receiver's clock.
	DefaultTolerance = 5 * time.Minute

	sigPrefix = "v1="
)

var (
	ErrInvalidTimestamp    = errors.New("signing: invalid timestamp header")
	ErrTimestampOutOfRange = errors.New("signing: timestamp outside tolerance")
	ErrInvalidSignature    = errors.New("signing: signature mismatch")
)

// Sign returns the Hookline-Signature header value for a request.
func Sign(secret string, ts time.Time, body []byte) string {
	return sigPrefix + hex.EncodeToString(mac(secret, strconv.FormatInt(ts.Unix(), 10), body))
}

func mac(secret, ts string, body []byte) []byte {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(ts))
	m.Write([]byte("."))
	m.Write(body)
	return m.Sum(nil)
}

// Verify checks a received request. tsHeader and sigHeader are the raw header
// values. The signature header may hold several space-separated signatures
// (this leaves room for secret rotation later); one valid match is enough.
func Verify(secret, tsHeader, sigHeader string, body []byte, now time.Time, tolerance time.Duration) error {
	sec, err := strconv.ParseInt(tsHeader, 10, 64)
	if err != nil {
		return ErrInvalidTimestamp
	}
	age := now.Sub(time.Unix(sec, 0))
	if age < 0 {
		age = -age
	}
	if age > tolerance {
		return ErrTimestampOutOfRange
	}

	// Sign over the header exactly as received, not a re-formatted number.
	expected := []byte(sigPrefix + hex.EncodeToString(mac(secret, tsHeader, body)))
	for _, candidate := range strings.Fields(sigHeader) {
		if hmac.Equal([]byte(candidate), expected) {
			return nil
		}
	}
	return ErrInvalidSignature
}
