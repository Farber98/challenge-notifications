-- +goose Up
-- The open rows by age, so the oldest one is the index's first entry and the
-- sampler reads it without touching the table.
CREATE INDEX ix_deliveries_created_at
    ON deliveries (created_at) WHERE state IN ('pending','sending');
