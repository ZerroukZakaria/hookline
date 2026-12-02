-- +goose Up
ALTER TABLE endpoints
    ADD COLUMN consecutive_failures integer NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    ADD COLUMN paused_until timestamptz;

-- +goose Down
ALTER TABLE endpoints
    DROP COLUMN paused_until,
    DROP COLUMN consecutive_failures;