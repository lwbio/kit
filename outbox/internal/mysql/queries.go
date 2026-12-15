package mysql

const Now = "UTC_TIMESTAMP(3)"
const AddDelay = "TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(3))"
const Wake = "TIMESTAMPDIFF(MICROSECOND,UTC_TIMESTAMP(3),MIN(CASE WHEN status=0 THEN next_retry_at ELSE locked_until END))"
const Purge = `DELETE FROM outbox_messages WHERE transport=? AND destination=? AND status=2
 AND delivered_at<TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(3)) ORDER BY delivered_at,id LIMIT ?`
