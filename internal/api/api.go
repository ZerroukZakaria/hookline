package api

import (
	"context"
	"net/http"
	"time"
)

// Pinger is the only thing the readiness probe needs from the database layer.
type Pinger interface {
	Ping(ctx context.Context) error
}

// Store is everything the API needs from the database layer.
type Store interface {
	Pinger
	KeyResolver
}

func NewHandler(st Store) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})

	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := st.Ping(ctx); err != nil {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	})

	// TEMPORARY: lets us verify auth by hand. Removed in 2c.
	mux.Handle("GET /v1/whoami", requireAuth(st, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, _ := AppIDFromContext(r.Context())
		writeJSON(w, http.StatusOK, map[string]string{"application_id": id})
	})))

	return mux
}