package mysql

const Schema = `CREATE TABLE IF NOT EXISTS idempotency_records (
 request_id VARCHAR(128) PRIMARY KEY,
 operation VARCHAR(255) NOT NULL, fingerprint VARCHAR(255) NOT NULL,
 result LONGBLOB, created_at DATETIME(3) NOT NULL DEFAULT (UTC_TIMESTAMP(3)),
 expires_at DATETIME(3) NOT NULL, KEY idx_expiry(expires_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin`
const Reserve = `INSERT INTO idempotency_records(request_id,operation,fingerprint,expires_at)
 VALUES(?,?,?,TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(3))) ON DUPLICATE KEY UPDATE request_id=request_id`
const Read = `SELECT operation,fingerprint,result,expires_at<=UTC_TIMESTAMP(3) FROM idempotency_records WHERE request_id=? FOR UPDATE`
const Reset = `UPDATE idempotency_records SET operation=?,fingerprint=?,result=NULL,created_at=UTC_TIMESTAMP(3),expires_at=TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(3)) WHERE request_id=?`
const Clean = `DELETE FROM idempotency_records WHERE expires_at<=? ORDER BY expires_at LIMIT 500`
