package postgres

const Schema = `CREATE TABLE IF NOT EXISTS idempotency_records (
 request_id VARCHAR(128) PRIMARY KEY,
 operation VARCHAR(255) NOT NULL, fingerprint VARCHAR(255) NOT NULL,
 result BYTEA, created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP, expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idempotency_expiry ON idempotency_records(expires_at)`
const Reserve = `INSERT INTO idempotency_records(request_id,operation,fingerprint,expires_at)
 VALUES($1,$2,$3,statement_timestamp()+$4*INTERVAL '1 microsecond') ON CONFLICT(request_id) DO NOTHING`
const Read = `SELECT operation,fingerprint,result,expires_at<=statement_timestamp() FROM idempotency_records WHERE request_id=$1 FOR UPDATE`
const Reset = `UPDATE idempotency_records SET operation=$1,fingerprint=$2,result=NULL,created_at=statement_timestamp(),expires_at=statement_timestamp()+$3*INTERVAL '1 microsecond' WHERE request_id=$4`
const Clean = `DELETE FROM idempotency_records WHERE request_id IN (SELECT request_id FROM idempotency_records WHERE expires_at<=$1 ORDER BY expires_at LIMIT 500 FOR UPDATE SKIP LOCKED)`
