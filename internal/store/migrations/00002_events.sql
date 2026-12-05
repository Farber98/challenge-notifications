-- +goose Up
CREATE TABLE events (
    event_id          text PRIMARY KEY,
    recipient_user_id text NOT NULL,
    title             text NOT NULL,
    body              text NOT NULL,
    priority          text NOT NULL CHECK (priority IN ('high', 'normal')),
    -- the upstream's clock, as it arrived: a value we cannot parse must not
    -- fail the insert, because a strange clock is still an event
    occurred_at       text NOT NULL,
    created_at        timestamptz NOT NULL DEFAULT now()
);
