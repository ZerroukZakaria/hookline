package store_test

import (
	"context"
	"errors"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"testing"

	"github.com/ZerroukZakaria/hookline/internal/store"
)

func newTestStore(t *testing.T) *store.Store {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	ctx := context.Background()

	pg, err := postgres.Run(ctx, "postgres:17",
		postgres.WithDatabase("hookline"),
		postgres.WithUsername("hookline"),
		postgres.WithPassword("hookline"),
		postgres.BasicWaitStrategies(),
	)
	testcontainers.CleanupContainer(t, pg)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}

	url, err := pg.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(ctx, url)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(st.Close)
	return st
}

func TestMigrate(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()

	n, err := st.Migrate(ctx)
	if err != nil {
		t.Fatalf("first migrate: %v", err)
	}
	if n == 0 {
		t.Fatal("expected migrations to be applied on a fresh database")
	}

	n, err = st.Migrate(ctx)
	if err != nil {
		t.Fatalf("second migrate: %v", err)
	}
	if n != 0 {
		t.Errorf("second migrate applied %d migrations, want 0 (idempotent)", n)
	}

	var exists bool
	err = st.Pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = 'applications')`,
	).Scan(&exists)
	if err != nil || !exists {
		t.Errorf("applications table missing (err=%v)", err)
	}
}

func requirePgCode(t *testing.T, err error, code string) {
	t.Helper()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != code {
		t.Fatalf("want postgres error %s, got: %v", code, err)
	}
}

func TestSchemaConstraints(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()
	if _, err := st.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	insertID := func(query string, args ...any) string {
		t.Helper()
		var id string
		if err := st.Pool.QueryRow(ctx, query, args...).Scan(&id); err != nil {
			t.Fatalf("insert: %v", err)
		}
		return id
	}

	appID := insertID(`INSERT INTO applications (name) VALUES ('acme') RETURNING id::text`)
	endpointID := insertID(
		`INSERT INTO endpoints (application_id, url, secret) VALUES ($1, 'https://example.com/hook', 's3cret') RETURNING id::text`,
		appID)
	eventID := insertID(
		`INSERT INTO events (application_id, type, payload, payload_hash, idempotency_key)
		 VALUES ($1, 'order.created', '{}'::jsonb, $2, 'key-1') RETURNING id::text`,
		appID, []byte{1})
	insertID(`INSERT INTO deliveries (event_id, endpoint_id) VALUES ($1, $2) RETURNING id::text`,
		eventID, endpointID)

	t.Run("duplicate idempotency key is rejected", func(t *testing.T) {
		_, err := st.Pool.Exec(ctx,
			`INSERT INTO events (application_id, type, payload, payload_hash, idempotency_key)
			 VALUES ($1, 'order.created', '{}'::jsonb, $2, 'key-1')`, appID, []byte{1})
		requirePgCode(t, err, "23505") // unique_violation
	})

	t.Run("one delivery per event and endpoint", func(t *testing.T) {
		_, err := st.Pool.Exec(ctx,
			`INSERT INTO deliveries (event_id, endpoint_id) VALUES ($1, $2)`, eventID, endpointID)
		requirePgCode(t, err, "23505")
	})

	t.Run("invalid delivery state is rejected", func(t *testing.T) {
		_, err := st.Pool.Exec(ctx, `UPDATE deliveries SET state = 'bogus'`)
		requirePgCode(t, err, "23514") // check_violation
	})

	t.Run("deleting an application cascades", func(t *testing.T) {
		if _, err := st.Pool.Exec(ctx, `DELETE FROM applications WHERE id = $1`, appID); err != nil {
			t.Fatal(err)
		}
		var n int
		if err := st.Pool.QueryRow(ctx, `SELECT count(*) FROM deliveries`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Errorf("deliveries left after cascade: %d", n)
		}
	})
}
