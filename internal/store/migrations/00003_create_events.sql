-- +goose Up
CREATE TABLE events (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    application_id  uuid NOT NULL REFERENCES applications(id) ON DELETE CASCADE,
    type            text NOT NULL,
    payload         jsonb NOT NULL,
    payload_hash    bytea NOT NULL,
    idempotency_key text NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    UNIQUE (application_id, idempotency_key)
);

-- +goose Down
DROP TABLE events;