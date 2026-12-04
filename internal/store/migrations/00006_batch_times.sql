-- +goose Up
ALTER TABLE batches
    ADD COLUMN failed_at     timestamptz,
    ADD COLUMN cancelling_at timestamptz,
    ADD COLUMN cancelled_at  timestamptz;

-- +goose Down
ALTER TABLE batches
    DROP COLUMN failed_at,
    DROP COLUMN cancelling_at,
    DROP COLUMN cancelled_at;
