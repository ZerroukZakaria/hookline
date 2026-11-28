package store_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

func TestApplicationKeys(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()
	if _, err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	hash := []byte("hash-of-key-1")
	appID, err := st.CreateApplication(ctx, "acme", hash, "hl_abcde")
	if err != nil {
		t.Fatalf("create application: %v", err)
	}

	got, err := st.ApplicationIDByKeyHash(ctx, hash)
	if err != nil || got != appID {
		t.Fatalf("lookup = (%q, %v), want (%q, nil)", got, err, appID)
	}

	if _, err := st.ApplicationIDByKeyHash(ctx, []byte("unknown")); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown key: err = %v, want ErrNotFound", err)
	}

	if _, err := st.Pool.Exec(ctx, `UPDATE api_keys SET revoked_at = now()`); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ApplicationIDByKeyHash(ctx, hash); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("revoked key: err = %v, want ErrNotFound", err)
	}
}
