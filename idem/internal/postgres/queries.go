package postgres

import _ "embed"

//go:embed migrations/001_idempotency.sql
var SchemaSQL string

const ReserveConflict = "ON CONFLICT(request_id) DO NOTHING"
const Clean = `DELETE FROM idempotency_records WHERE request_id IN (SELECT request_id FROM idempotency_records WHERE expires_at<=? ORDER BY expires_at LIMIT 500 FOR UPDATE SKIP LOCKED)`
