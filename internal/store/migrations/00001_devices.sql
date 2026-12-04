-- +goose Up
CREATE TABLE devices (
    token      text PRIMARY KEY,
    user_id    text NOT NULL,
    platform   text NOT NULL,
    state      text NOT NULL CHECK (state IN ('active', 'removed')),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX ix_devices_user_id ON devices (user_id);
