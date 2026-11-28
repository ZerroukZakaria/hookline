package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/ZerroukZakaria/hookline/internal/auth"
	"github.com/ZerroukZakaria/hookline/internal/store"
)

// KeyResolver maps an API key hash to an application ID.
type KeyResolver interface {
	ApplicationIDByKeyHash(ctx context.Context, hash []byte) (string, error)
}

type appIDKey struct{}

func withAppID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, appIDKey{}, id)
}

// AppIDFromContext returns the authenticated application's ID.
func AppIDFromContext(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(appIDKey{}).(string)
	return id, ok
}

func requireAuth(keys KeyResolver, log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, ok := auth.ParseBearer(r.Header.Get("Authorization"))
		if !ok {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, "unauthorized", "missing or malformed Authorization header")
			return
		}

		appID, err := keys.ApplicationIDByKeyHash(r.Context(), auth.Hash(token))
		switch {
		case errors.Is(err, store.ErrNotFound):
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, "unauthorized", "invalid or revoked API key")
		case err != nil:
			log.Error("api key lookup failed", "error", err)
			writeError(w, http.StatusInternalServerError, "internal_error", "internal error")
		default:
			next.ServeHTTP(w, r.WithContext(withAppID(r.Context(), appID)))
		}
	})
}
