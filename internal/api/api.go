package api

import (
	"context"
	"log/slog"
	"net/http"
	"time"
)

// Pinger is what the readiness probe needs from the database layer.
type Pinger interface {
	Ping(ctx context.Context) error
}

// Store is everything the API needs from the database layer.
type Store interface {
	Pinger
	KeyResolver
	EndpointStore
	EventStore
	DeliveryStore
}

type Options struct {
	Logger             *slog.Logger
	AllowHTTPEndpoints bool
}

type server struct {
	st        Store
	log       *slog.Logger
	allowHTTP bool
}

func NewHandler(st Store, opts Options) http.Handler {
	log := opts.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	s := &server{st: st, log: log, allowHTTP: opts.AllowHTTPEndpoints}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /readyz", s.readyz)

	mux.Handle("POST /v1/endpoints", s.authed(s.createEndpoint))
	mux.Handle("GET /v1/endpoints", s.authed(s.listEndpoints))
	mux.Handle("GET /v1/endpoints/{id}", s.authed(s.getEndpoint))
	mux.Handle("PATCH /v1/endpoints/{id}", s.authed(s.updateEndpoint))
	mux.Handle("DELETE /v1/endpoints/{id}", s.authed(s.deleteEndpoint))

	mux.Handle("POST /v1/events", s.authed(s.createEvent))
	mux.Handle("GET /v1/events/{id}", s.authed(s.getEvent))

	mux.Handle("GET /v1/deliveries", s.authed(s.listDeliveries))
	mux.Handle("GET /v1/deliveries/{id}", s.authed(s.getDelivery))
	mux.Handle("POST /v1/deliveries/{id}/replay", s.authed(s.replayDelivery))
	return accessLog(log, mux)
}

func (s *server) authed(h http.HandlerFunc) http.Handler {
	return requireAuth(s.st, s.log, h)
}

func (s *server) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.st.Ping(ctx); err != nil {
		s.log.Warn("readiness check failed", "error", err)
		http.Error(w, "database unavailable", http.StatusServiceUnavailable)
		return
	}
	_, _ = w.Write([]byte("ok"))
}
