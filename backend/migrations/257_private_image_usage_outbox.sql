-- Additive. Keep this table on application rollback: older versions do not
-- drain it. Only a committed billing + usage_logs transaction removes a row.
CREATE TABLE IF NOT EXISTS private_image_usage_outbox (
    id BIGSERIAL PRIMARY KEY,
    request_id VARCHAR(255) NOT NULL,
    api_key_id BIGINT NOT NULL,
    request_fingerprint VARCHAR(64) NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW() + INTERVAL '30 seconds',
    attempts INTEGER NOT NULL DEFAULT 0,
    UNIQUE (request_id, api_key_id)
);

CREATE INDEX IF NOT EXISTS private_image_usage_outbox_due
    ON private_image_usage_outbox(next_attempt_at, id);
