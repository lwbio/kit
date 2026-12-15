package postgres

import _ "embed"

//go:embed migrations/001_outbox.sql
var SchemaSQL string

const Now = "statement_timestamp()"
const AddDelay = "statement_timestamp() + ? * INTERVAL '1 microsecond'"
const Wake = "CAST(EXTRACT(EPOCH FROM (MIN(CASE WHEN status=0 THEN next_retry_at ELSE locked_until END)-statement_timestamp()))*1000000 AS BIGINT)"
const Purge = `DELETE FROM outbox_messages WHERE id IN (SELECT id FROM outbox_messages
 WHERE transport=? AND destination=? AND status=2 AND delivered_at<statement_timestamp()+? * INTERVAL '1 microsecond'
 ORDER BY delivered_at,id LIMIT ? FOR UPDATE SKIP LOCKED)`
