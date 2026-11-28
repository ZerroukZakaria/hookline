package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"strings"
)

const keyPrefix = "hl_"

// Key holds a freshly generated API key. Raw is shown to the user once
// and never stored; only Hash and Prefix go to the database.
type Key struct {
	Raw    string
	Prefix string
	Hash   []byte
}

func NewKey() (Key, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return Key{}, err
	}
	raw := keyPrefix + base64.RawURLEncoding.EncodeToString(b)
	return Key{Raw: raw, Prefix: raw[:8], Hash: Hash(raw)}, nil
}

func Hash(raw string) []byte {
	sum := sha256.Sum256([]byte(raw))
	return sum[:]
}

// ParseBearer extracts the token from an "Authorization: Bearer <token>" header.
func ParseBearer(header string) (string, bool) {
	const p = "Bearer "
	if len(header) <= len(p) || !strings.EqualFold(header[:len(p)], p) {
		return "", false
	}
	token := strings.TrimSpace(header[len(p):])
	return token, token != ""
}
