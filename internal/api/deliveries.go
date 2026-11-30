package api

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

const (
	defaultListLimit = 50
	maxListLimit     = 200
)

var validDeliveryStates = map[string]bool{"pending": true, "delivered": true, "dead": true}

// DeliveryStore is the delivery persistence the handlers need.
type DeliveryStore interface {
	ListDeliveries(ctx context.Context, appID, state string, limit int) ([]store.DeliverySummary, error)
	GetDelivery(ctx context.Context, appID, id string) (store.DeliverySummary, []store.Attempt, error)
	ReplayDelivery(ctx context.Context, appID, id string) (store.DeliverySummary, error)
}

type deliveryItemResponse struct {
	ID            string     `json:"id"`
	EventID       string     `json:"event_id"`
	EventType     string     `json:"event_type"`
	EndpointID    string     `json:"endpoint_id"`
	State         string     `json:"state"`
	AttemptCount  int        `json:"attempt_count"`
	NextAttemptAt time.Time  `json:"next_attempt_at"`
	LastError     *string    `json:"last_error"`
	CreatedAt     time.Time  `json:"created_at"`
	DeliveredAt   *time.Time `json:"delivered_at"`
}

type attemptResponse struct {
	Number     int       `json:"attempt_number"`
	StartedAt  time.Time `json:"started_at"`
	DurationMS int       `json:"duration_ms"`
	StatusCode *int      `json:"status_code"`
	Error      *string   `json:"error"`
	Snippet    *string   `json:"response_snippet"`
}

type deliveryDetailResponse struct {
	deliveryItemResponse
	Attempts []attemptResponse `json:"attempts"`
}

func toDeliveryItem(d store.DeliverySummary) deliveryItemResponse {
	return deliveryItemResponse{
		ID: d.ID, EventID: d.EventID, EventType: d.EventType, EndpointID: d.EndpointID,
		State: d.State, AttemptCount: d.AttemptCount, NextAttemptAt: d.NextAttemptAt,
		LastError: d.LastError, CreatedAt: d.CreatedAt, DeliveredAt: d.DeliveredAt,
	}
}

func parseListLimit(raw string) (int, bool) {
	if raw == "" {
		return defaultListLimit, true
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 0, false
	}
	return min(n, maxListLimit), true
}

func (s *server) listDeliveries(w http.ResponseWriter, r *http.Request) {
	appID, _ := AppIDFromContext(r.Context())

	state := r.URL.Query().Get("state")
	if state != "" && !validDeliveryStates[state] {
		writeError(w, http.StatusBadRequest, "validation_error", "state must be one of: pending, delivered, dead")
		return
	}
	limit, ok := parseListLimit(r.URL.Query().Get("limit"))
	if !ok {
		writeError(w, http.StatusBadRequest, "validation_error", "limit must be a positive integer")
		return
	}

	list, err := s.st.ListDeliveries(r.Context(), appID, state, limit)
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	out := make([]deliveryItemResponse, 0, len(list))
	for _, d := range list {
		out = append(out, toDeliveryItem(d))
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *server) getDelivery(w http.ResponseWriter, r *http.Request) {
	appID, _ := AppIDFromContext(r.Context())

	sum, attempts, err := s.st.GetDelivery(r.Context(), appID, r.PathValue("id"))
	if err != nil {
		s.storeError(w, r, err, "delivery")
		return
	}
	out := make([]attemptResponse, 0, len(attempts))
	for _, a := range attempts {
		out = append(out, attemptResponse{
			Number: a.Number, StartedAt: a.StartedAt, DurationMS: a.DurationMS,
			StatusCode: a.StatusCode, Error: a.Error, Snippet: a.Snippet,
		})
	}
	writeJSON(w, http.StatusOK, deliveryDetailResponse{deliveryItemResponse: toDeliveryItem(sum), Attempts: out})
}

func (s *server) replayDelivery(w http.ResponseWriter, r *http.Request) {
	appID, _ := AppIDFromContext(r.Context())

	sum, err := s.st.ReplayDelivery(r.Context(), appID, r.PathValue("id"))
	if errors.Is(err, store.ErrNotReplayable) {
		writeError(w, http.StatusConflict, "not_replayable", "only dead deliveries can be replayed")
		return
	}
	if err != nil {
		s.storeError(w, r, err, "delivery")
		return
	}
	writeJSON(w, http.StatusOK, toDeliveryItem(sum))
}
