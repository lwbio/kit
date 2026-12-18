package mysql

import _ "embed"

//go:embed migrations/001_idempotency.sql
var SchemaSQL string

const ReserveConflict = "ON DUPLICATE KEY UPDATE request_id=request_id"
const Clean = `DELETE FROM idempotency_records WHERE expires_at<=? ORDER BY expires_at LIMIT 500`
