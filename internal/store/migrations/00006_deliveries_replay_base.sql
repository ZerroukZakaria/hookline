-- +goose Up
ALTER TABLE deliveries
    ADD COLUMN replay_base integer NOT NULL DEFAULT 0 CHECK (replay_base >= 0);

-- +goose Down
ALTER TABLE deliveries DROP COLUMN replay_base;