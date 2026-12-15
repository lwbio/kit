CREATE TABLE IF NOT EXISTS outbox_messages (
 id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 message_id VARCHAR(64) NOT NULL UNIQUE, trace_id CHAR(32),
 transport VARCHAR(32) NOT NULL, destination VARCHAR(128) NOT NULL,
 topic VARCHAR(255) NOT NULL, content_type VARCHAR(128) NOT NULL, headers JSONB, body BYTEA NOT NULL,
 status SMALLINT NOT NULL DEFAULT 0, attempt_count BIGINT NOT NULL DEFAULT 0, failure_count BIGINT NOT NULL DEFAULT 0,
 next_retry_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
 locked_by VARCHAR(128), lock_token VARCHAR(64), locked_until TIMESTAMPTZ,
 last_error_code VARCHAR(64), last_error TEXT, delivered_at TIMESTAMPTZ,
 created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox_messages(transport,destination,status,next_retry_at,id);
CREATE INDEX IF NOT EXISTS outbox_lease ON outbox_messages(transport,destination,status,locked_until,id);
CREATE INDEX IF NOT EXISTS outbox_cleanup ON outbox_messages(transport,destination,status,delivered_at,id);
CREATE INDEX IF NOT EXISTS outbox_trace ON outbox_messages(trace_id);
