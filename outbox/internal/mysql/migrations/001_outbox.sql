CREATE TABLE IF NOT EXISTS outbox_messages (
 id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
 message_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
 trace_id CHAR(32), transport VARCHAR(32) NOT NULL, destination VARCHAR(128) NOT NULL,
 topic VARCHAR(255) NOT NULL, content_type VARCHAR(128) NOT NULL, headers JSON, body MEDIUMBLOB NOT NULL,
 status TINYINT UNSIGNED NOT NULL DEFAULT 0,
 attempt_count INT UNSIGNED NOT NULL DEFAULT 0, failure_count INT UNSIGNED NOT NULL DEFAULT 0,
 next_retry_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
 locked_by VARCHAR(128), lock_token VARCHAR(64), locked_until DATETIME(3),
 last_error_code VARCHAR(64), last_error TEXT, delivered_at DATETIME(3),
 created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
 updated_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
 KEY idx_pending(transport,destination,status,next_retry_at,id),
 KEY idx_lease(transport,destination,status,locked_until,id),
 KEY idx_cleanup(transport,destination,status,delivered_at,id),
 KEY idx_trace(trace_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
