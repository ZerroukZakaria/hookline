package api

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

const maxEventBodyBytes = 256 << 10 // 256 KiB

// EventStore is the event persistence the handlers need.
type EventStore interface {
	CreateEvent(ctx context.Context, appID, eventType string, payload json.RawMessage, payloadHash []byte, idempotencyKey string) (store.Event, bool, error)
	GetEvent(ctx context.Context, appID, id string) (store.Event, []store.Delivery, error)
}

type createEventRequest struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

type eventResponse struct {
	ID        string    `json:"id"`
	Type      string    `json:"type"`
	CreatedAt time.Time `json:"created_at"`
}

type deliveryResponse struct {
	ID            string     `json:"id"`
	EndpointID    string     `json:"endpoint_id"`
	State         string     `json:"state"`
	AttemptCount  int        `json:"attempt_count"`
	NextAttemptAt time.Time  `json:"next_attempt_at"`
	LastError     *string    `json:"last_error"`
	CreatedAt     time.Time  `json:"created_at"`
	DeliveredAt   *time.Time `json:"delivered_at"`
}

type eventDetailResponse struct {
	ID         string             `json:"id"`
	Type       string             `json:"type"`
	Payload    json.RawMessage    `json:"payload"`
	CreatedAt  time.Time          `json:"created_at"`
	Deliveries []deliveryResponse `json:"deliveries"`
}

func (s *server) createEvent(w http.ResponseWriter, r *http.Request) {
	appID, _ := AppIDFromContext(r.Context())

	idemKey := r.Header.Get("Idempotency-Key")
	if err := validateIdempotencyKey(idemKey); err != nil {
		writeError(w, http.StatusBadRequest, "validation_error", err.Error())
		return
	}

	raw, ok := readBody(w, r, maxEventBodyBytes)
	if !ok {
		return
	}
	var req createEventRequest
	if !parseJSON(w, raw, &req) {
		return
	}
	if err := validateEventType(req.Type); err != nil {
		writeError(w, http.StatusBadRequest, "validation_error", err.Error())
		return
	}
	// A missing payload leaves Payload empty, and "null", arrays and strings
	// don't start with '{', so this one check rejects all of them.
	if len(req.Payload) == 0 || req.Payload[0] != '{' {
		writeError(w, http.StatusBadRequest, "validation_error", "payload must be a JSON object")
		return
	}

	sum := sha256.Sum256(raw) // the idempotency fingerprint is the raw request body
	ev, created, err := s.st.CreateEvent(r.Context(), appID, req.Type, req.Payload, sum[:], idemKey)
	switch {
	case errors.Is(err, store.ErrIdempotencyConflict):
		writeError(w, http.StatusUnprocessableEntity, "idempotency_conflict",
			"this Idempotency-Key was already used with a different request body")
		return
	case err != nil:
		s.internalError(w, r, err)
		return
	}

	w.Header().Set("Location", "/v1/events/"+ev.ID)
	status := http.StatusCreated
	if !created {
		status = http.StatusOK
		w.Header().Set("Idempotent-Replayed", "true")
	}
	writeJSON(w, status, eventResponse{ID: ev.ID, Type: ev.Type, CreatedAt: ev.CreatedAt})
}

func (s *server) getEvent(w http.ResponseWriter, r *http.Request) {
	appID, _ := AppIDFromContext(r.Context())

	ev, deliveries, err := s.st.GetEvent(r.Context(), appID, r.PathValue("id"))
	if err != nil {
		s.storeError(w, r, err, "event")
		return
	}

	out := make([]deliveryResponse, 0, len(deliveries))
	for _, d := range deliveries {
		out = append(out, deliveryResponse{
			ID: d.ID, EndpointID: d.EndpointID, State: d.State, AttemptCount: d.AttemptCount,
			NextAttemptAt: d.NextAttemptAt, LastError: d.LastError,
			CreatedAt: d.CreatedAt, DeliveredAt: d.DeliveredAt,
		})
	}
	writeJSON(w, http.StatusOK, eventDetailResponse{
		ID: ev.ID, Type: ev.Type, Payload: ev.Payload, CreatedAt: ev.CreatedAt, Deliveries: out,
	})
}
