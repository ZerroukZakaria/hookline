-- +goose Up
CREATE TABLE api_keys (
    id             uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    application_id uuid NOT NULL REFERENCES applications(id) ON DELETE CASCADE,
    key_hash       bytea NOT NULL UNIQUE,
    prefix         text NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    revoked_at     timestamptz
);
CREATE INDEX api_keys_application_id_idx ON api_keys (application_id);

CREATE TABLE endpoints (
    id             uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    application_id uuid NOT NULL REFERENCES applications(id) ON DELETE CASCADE,
    url            text NOT NULL,
    secret         text NOT NULL,
    event_types    text[] NOT NULL DEFAULT '{}',
    enabled        boolean NOT NULL DEFAULT true,
    created_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX endpoints_application_id_idx ON endpoints (application_id);

-- +goose Down
DROP TABLE endpoints;
DROP TABLE api_keys;