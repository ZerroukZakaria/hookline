package api

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
)

const (
	maxURLLength    = 2048
	maxEventTypes   = 50
	maxEventTypeLen = 100
)

// validateEndpointURL does string-level checks only. It does NOT stop
// requests to private addresses (SSRF); that needs DNS-time checks at
// delivery and comes in milestone 4. The returned messages are shown to API clients.
func validateEndpointURL(raw string, allowHTTP bool) error {
	if len(raw) > maxURLLength {
		return fmt.Errorf("url must be at most %d characters", maxURLLength)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return errors.New("url is not valid")
	}
	switch {
	case u.Scheme == "https":
	case u.Scheme == "http" && allowHTTP:
	case allowHTTP:
		return errors.New("url scheme must be http or https")
	default:
		return errors.New("url scheme must be https")
	}
	if u.Hostname() == "" {
		return errors.New("url must include a host")
	}
	if u.User != nil {
		return errors.New("url must not contain credentials")
	}
	return nil
}

func validateEventType(t string) error {
	if t == "" || len(t) > maxEventTypeLen {
		return fmt.Errorf("event type must be 1 to %d characters", maxEventTypeLen)
	}
	if strings.ContainsAny(t, " \t\r\n") {
		return errors.New("event type must not contain whitespace")
	}
	return nil
}

func validateEventTypes(types []string) error {
	if len(types) > maxEventTypes {
		return fmt.Errorf("at most %d event types are allowed", maxEventTypes)
	}
	for _, t := range types {
		if err := validateEventType(t); err != nil {
			return err
		}
	}
	return nil
}

func validateIdempotencyKey(k string) error {
	if k == "" {
		return errors.New("the Idempotency-Key header is required")
	}
	if len(k) > 255 {
		return errors.New("the Idempotency-Key header must be at most 255 characters")
	}
	for i := 0; i < len(k); i++ {
		if k[i] < 0x21 || k[i] > 0x7e {
			return errors.New("the Idempotency-Key header must be printable ASCII without spaces")
		}
	}
	return nil
}
