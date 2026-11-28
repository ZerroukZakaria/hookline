package auth

import (
	"crypto/rand"
	"encoding/base64"
)

const secretPrefix = "whsec_"

// NewSecret generates an endpoint signing secret. Unlike API keys, secrets
// must be stored in plaintext because HMAC signing needs the original value.
func NewSecret() (string, error) {
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return secretPrefix + base64.RawURLEncoding.EncodeToString(b), nil
}
