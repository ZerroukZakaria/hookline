-- +goose Up
CREATE TABLE deliveries (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id        uuid NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    endpoint_id     uuid NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
    state           text NOT NULL DEFAULT 'pending'
                    CHECK (state IN ('pending', 'delivered', 'dead')),
    attempt_count   integer NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    locked_until    timestamptz,
    last_error      text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    delivered_at    timestamptz,
    UNIQUE (event_id, endpoint_id)
);

-- The worker's claim query only looks at pending rows, so index only those.
CREATE INDEX deliveries_claim_idx ON deliveries (next_attempt_at) WHERE state = 'pending';
CREATE INDEX deliveries_endpoint_id_idx ON deliveries (endpoint_id);

CREATE TABLE delivery_attempts (
    id               bigserial PRIMARY KEY,
    delivery_id      uuid NOT NULL REFERENCES deliveries(id) ON DELETE CASCADE,
    attempt_number   integer NOT NULL,
    started_at       timestamptz NOT NULL,
    duration_ms      integer NOT NULL,
    status_code      integer,
    error            text,
    response_snippet text
);
CREATE INDEX delivery_attempts_delivery_id_idx ON delivery_attempts (delivery_id);

-- +goose Down
DROP TABLE delivery_attempts;
DROP TABLE deliveries;