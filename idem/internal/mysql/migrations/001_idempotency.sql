CREATE TABLE IF NOT EXISTS idempotency_records (
 request_id VARCHAR(128) PRIMARY KEY,
 operation VARCHAR(255) NOT NULL, fingerprint VARCHAR(255) NOT NULL,
 result LONGBLOB, created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
 expires_at DATETIME(3) NOT NULL, KEY idx_expiry(expires_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
