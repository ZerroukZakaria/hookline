-- +goose Up
CREATE UNIQUE INDEX delivery_attempts_delivery_attempt_key
    ON delivery_attempts (delivery_id, attempt_number);
-- The unique index starts with delivery_id, so the old plain index is redundant.
DROP INDEX delivery_attempts_delivery_id_idx;

-- +goose Down
CREATE INDEX delivery_attempts_delivery_id_idx ON delivery_attempts (delivery_id);
DROP INDEX delivery_attempts_delivery_attempt_key;