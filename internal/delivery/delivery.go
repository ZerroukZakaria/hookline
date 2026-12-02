// Package delivery sends one webhook attempt and reports the outcome.
package delivery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/signing"
	"github.com/ZerroukZakaria/hookline/internal/store"
)

const (
	maxSnippetBytes = 2048
	maxDrainBytes   = 64 << 10
	userAgent       = "Hookline/1"
)

type Sender struct {
	client *http.Client
	policy RetryPolicy
	now    func() time.Time
	rand   func() float64
}

// New returns a Sender. Redirects are never followed: a 3xx counts as a
// failure. Unless allowPrivate is true, connections to loopback, private,
// link-local and other non-public addresses are refused (SSRF protection).
func New(timeout time.Duration, policy RetryPolicy, allowPrivate bool) *Sender {
	return &Sender{
		client: &http.Client{
			Timeout:   timeout,
			Transport: newTransport(allowPrivate),
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		policy: policy,
		now:    time.Now,
		rand:   rand.Float64,
	}
}

type envelope struct {
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	CreatedAt time.Time       `json:"created_at"`
	Data      json.RawMessage `json:"data"`
}

// Send makes one delivery attempt. It never returns an error: every outcome,
// including network failures, is described by the AttemptResult. A failed
// attempt either carries a RetryIn delay or, when the retry budget (counted
// since the last replay) is exhausted, GiveUp.
func (s *Sender) Send(ctx context.Context, c store.Claim) store.AttemptResult {
	startedAt := s.now()
	t0 := time.Now()
	res := store.AttemptResult{StartedAt: startedAt}
	finish := func() store.AttemptResult {
		res.Duration = time.Since(t0)
		if res.Delivered {
			return res
		}
		used := c.AttemptsUsed()
		if s.policy.Exhausted(used) {
			res.GiveUp = true
			res.Error = fmt.Sprintf("%s (giving up after %d attempts)", res.Error, used)
		} else {
			res.RetryIn = s.policy.Delay(used, s.rand)
		}
		return res
	}

	body, err := json.Marshal(envelope{
		ID: c.EventID, Type: c.EventType, CreatedAt: c.EventCreatedAt.UTC(), Data: c.Payload,
	})
	if err != nil {
		res.Error = "build body: " + err.Error()
		return finish()
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL, bytes.NewReader(body))
	if err != nil {
		res.Error = "build request: " + describeError(err)
		return finish()
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set(signing.HeaderEventID, c.EventID)
	req.Header.Set(signing.HeaderEventType, c.EventType)
	req.Header.Set(signing.HeaderTimestamp, strconv.FormatInt(startedAt.Unix(), 10))
	req.Header.Set(signing.HeaderSignature, signing.Sign(c.Secret, startedAt, body))

	resp, err := s.client.Do(req)
	if err != nil {
		res.Error = describeError(err)
		return finish()
	}
	defer resp.Body.Close()

	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, maxSnippetBytes))
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxDrainBytes)) // lets the connection be reused

	code := resp.StatusCode
	res.StatusCode = &code
	res.Snippet = string(snippet)
	switch {
	case code >= 200 && code < 300:
		res.Delivered = true
	case code >= 300 && code < 400:
		res.Error = fmt.Sprintf("HTTP %d (redirects are not followed)", code)
	default:
		res.Error = fmt.Sprintf("HTTP %d", code)
	}
	return finish()
}

func describeError(err error) string {
	var ue *url.Error
	if errors.As(err, &ue) {
		err = ue.Err
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return "timeout: " + err.Error()
	}
	return err.Error()
}
