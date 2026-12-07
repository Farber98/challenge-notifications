-- +goose Up
ALTER TABLE deliveries
    ADD COLUMN state           text NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending','sending','delivered','expired','failed','cancelled')),
    ADD COLUMN attempts        integer NOT NULL DEFAULT 0,
    ADD COLUMN next_attempt_at timestamptz NOT NULL DEFAULT now(),
    -- the gateway's last status: null when the pair was never pushed,
    -- 0 when a push got no answer
    ADD COLUMN last_status     integer,
    ADD COLUMN delivered_at    timestamptz,
    -- when the row last changed: the debugging answer to what happened here
    ADD COLUMN updated_at      timestamptz NOT NULL DEFAULT now();

CREATE INDEX ix_deliveries_recipient_user_id_position
    ON deliveries (recipient_user_id, position) WHERE state IN ('pending','sending');
CREATE INDEX ix_deliveries_state_next_attempt_at ON deliveries (state, next_attempt_at);
