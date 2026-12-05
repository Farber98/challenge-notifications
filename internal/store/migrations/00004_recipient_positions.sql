-- +goose Up
CREATE TABLE recipient_positions (
    recipient_user_id text PRIMARY KEY,
    last_position     bigint NOT NULL
);
