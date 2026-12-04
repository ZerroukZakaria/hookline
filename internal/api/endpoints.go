package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/ZerroukZakaria/hookline/internal/auth"
	"github.com/ZerroukZakaria/hookline/internal/store"
)

const maxBodyBytes = 64 << 10 // 64 KiB for management requests

// EndpointStore is the endpoint persistence the handlers need.
type EndpointStore interface {
	CreateEndpoint(ctx context.Context, appID, url, secret string, eventTypes []string) (store.Endpoint, error)
	ListEndpoints(ctx context.Context, appID string) ([]store.Endpoint, error)
	GetEndpoint(ctx context.Context, appID, id string) (store.Endpoint, error)
	UpdateEndpoint(ctx context.Context, appID, id string, p store.EndpointPatch) (store.Endpoint, error)
	DeleteEndpoint(ctx context.Context, appID, id string) error
}

type createEndpointRequest struct {
	URL        string   `json:"url"`
	EventTypes []string `json:"event_types"`
}

// In a PATCH, a nil pointer means "field not provided".
type patchEndpointRequest struct {
	URL        *string   `json:"url"`
	EventTypes *[]string `json:"event_types"`
	Enabled    *bool     `json:"enabled"`
}

type endpointResponse struct {
	ID                  string     `json:"id"`
	URL                 string     `json:"url"`
	EventTypes          []string   `json:"event_types"`
	Enabled             bool       `json:"enabled"`
	CreatedAt           time.Time  `json:"created_at"`
	ConsecutiveFailures int        `json:"consecutive_failures"`
	PausedUntil         *time.Time `json:"paused_until"`
	Secret              string     `json:"secret,omitempty"`
}

func toEndpointResponse(e store.Endpoint, withSecret bool) endpointResponse {
	types := e.EventTypes
	if types == nil {
		types = []string{}
	}
	resp := endpointResponse{
		ID: e.ID, URL: e.URL, EventTypes: types, Enabled: e.Enabled, CreatedAt: e.CreatedAt,
		ConsecutiveFailures: e.ConsecutiveFailures, PausedUntil: e.PausedUntil,
	}
	if withSecret {
		resp.Secret = e.Secret
	}
	return resp
}

// readBody reads at most limit bytes of the request body. On failure it
// writes the error response itself and returns false.
func readBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large",
				fmt.Sprintf("body must be at most %d bytes", limit))
		} else {
			writeError(w, http.StatusBadRequest, "invalid_json", "could not read request body")
		}
		return nil, false
	}
	return raw, true
}

// parseJSON decodes exactly one JSON object from raw, rejecting unknown
// fields and trailing data. On failure it writes the error response itself.
func parseJSON(w http.ResponseWriter, raw []byte, dst any) bool {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()

	err := dec.Decode(dst)
	if err == nil {
		if _, tokErr := dec.Token(); tokErr != io.EOF {
			err = errors.New("body must contain a single JSON object")
		}
	}
	if err == nil {
		return true
	}
	if errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "invalid_json", "request body is empty")
	} else {
		writeError(w, http.StatusBadRequest, "invalid_json", "invalid JSON body: "+err.Error())
	}
	return false
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	raw, ok := readBody(w, r, maxBodyBytes)
	if !ok {
		return false
	}
	return parseJSON(w, raw, dst)
}

func (s *server) internalError(w http.ResponseWriter, r *http.Request, err error) {
	s.log.Error("request failed", "request_id", RequestIDFromContext(r.Context()),
		"method", r.Method, "path", r.URL.Path, "error", err)
	writeError(w, http.StatusInternalServerError, "internal_error", "internal error")
}

func (s *server) storeError(w http.ResponseWriter, r *http.Request, err error, resource string) {
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", resource+" not found")
		return
	}
	s.internalError(w, r, err)
}

func (s *server) createEndpoint(w http.ResponseWriter, r *http.Request) {
	appID, _ := AppIDFromContext(r.Context())

	var req createEndpointRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if err := validateEndpointURL(req.URL, s.allowHTTP); err != nil {
		writeError(w, http.StatusBadRequest, "validation_error", err.Error())
		return
	}
	if err := validateEventTypes(req.EventTypes); err != nil {
		writeError(w, http.StatusBadRequest, "validation_error", err.Error())
		return
	}

	secret, err := auth.NewSecret()
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	ep, err := s.st.CreateEndpoint(r.Context(), appID, req.URL, secret, req.EventTypes)
	if err != nil {
		s.internalError(w, r, err)
		return
	}

	// The only response that ever contains the secret.
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Location", "/v1/endpoints/"+ep.ID)
	writeJSON(w, http.StatusCreated, toEndpointResponse(ep, true))
}

func (s *server) listEndpoints(w http.ResponseWriter, r *http.Request) {
	appID, _ := AppIDFromContext(r.Context())
	list, err := s.st.ListEndpoints(r.Context(), appID)
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	out := make([]endpointResponse, 0, len(list)) // non-nil, so an empty list encodes as [] not null
	for _, e := range list {
		out = append(out, toEndpointResponse(e, false))
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *server) getEndpoint(w http.ResponseWriter, r *http.Request) {
	appID, _ := AppIDFromContext(r.Context())
	ep, err := s.st.GetEndpoint(r.Context(), appID, r.PathValue("id"))
	if err != nil {
		s.storeError(w, r, err, "endpoint")
		return
	}
	writeJSON(w, http.StatusOK, toEndpointResponse(ep, false))
}

func (s *server) updateEndpoint(w http.ResponseWriter, r *http.Request) {
	appID, _ := AppIDFromContext(r.Context())

	var req patchEndpointRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.URL == nil && req.EventTypes == nil && req.Enabled == nil {
		writeError(w, http.StatusBadRequest, "validation_error",
			"no fields to update; provide url, event_types or enabled")
		return
	}

	patch := store.EndpointPatch{Enabled: req.Enabled}
	if req.URL != nil {
		if err := validateEndpointURL(*req.URL, s.allowHTTP); err != nil {
			writeError(w, http.StatusBadRequest, "validation_error", err.Error())
			return
		}
		patch.URL = req.URL
	}
	if req.EventTypes != nil {
		if err := validateEventTypes(*req.EventTypes); err != nil {
			writeError(w, http.StatusBadRequest, "validation_error", err.Error())
			return
		}
		patch.EventTypes = *req.EventTypes
		if patch.EventTypes == nil {
			patch.EventTypes = []string{}
		}
	}

	ep, err := s.st.UpdateEndpoint(r.Context(), appID, r.PathValue("id"), patch)
	if err != nil {
		s.storeError(w, r, err, "endpoint")
		return
	}
	writeJSON(w, http.StatusOK, toEndpointResponse(ep, false))
}

func (s *server) deleteEndpoint(w http.ResponseWriter, r *http.Request) {
	appID, _ := AppIDFromContext(r.Context())
	if err := s.st.DeleteEndpoint(r.Context(), appID, r.PathValue("id")); err != nil {
		s.storeError(w, r, err, "endpoint")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
