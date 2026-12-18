CREATE TABLE IF NOT EXISTS idempotency_records (
 request_id VARCHAR(128) PRIMARY KEY,
 operation VARCHAR(255) NOT NULL, fingerprint VARCHAR(255) NOT NULL,
 result BYTEA, created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP, expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idempotency_expiry ON idempotency_records(expires_at);
