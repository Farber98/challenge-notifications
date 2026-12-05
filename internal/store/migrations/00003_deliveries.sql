-- +goose Up
CREATE TABLE deliveries (
    event_id          text NOT NULL REFERENCES events (event_id),
    token             text NOT NULL,
    -- the recipient is carried here so the ordering gate reads one table
    recipient_user_id text NOT NULL,
    position          bigint NOT NULL,
    created_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, token)
);
