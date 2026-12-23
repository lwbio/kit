package outbox

import "context"

// Inspector reads metadata on one route. Payload, headers and lease tokens
// are intentionally excluded from operations responses.
type Inspector interface {
	Get(context.Context, string) (Record, error)
	List(context.Context, uint64, int) ([]Record, error)
}

func (o *Outbox) Get(ctx context.Context, id string) (Record, error) {
	s, ok := o.store.(Inspector)
	if !ok {
		return Record{}, ErrInvalidConfig
	}
	return s.Get(ctx, id)
}
func (o *Outbox) List(ctx context.Context, after uint64, limit int) ([]Record, error) {
	s, ok := o.store.(Inspector)
	if !ok {
		return nil, ErrInvalidConfig
	}
	return s.List(ctx, after, limit)
}

func (s *sqlStore) Get(ctx context.Context, id string) (Record, error) {
	if id == "" {
		return Record{}, ErrInvalidMessage
	}
	rs, err := s.inspect(ctx, "message_id=?", id, 1)
	if err != nil {
		return Record{}, err
	}
	if len(rs) == 0 {
		return Record{}, ErrNotFound
	}
	return rs[0], nil
}
func (s *sqlStore) List(ctx context.Context, after uint64, limit int) ([]Record, error) {
	if limit < 1 || limit > 1000 {
		return nil, ErrInvalidConfig
	}
	return s.inspect(ctx, "id>?", after, limit)
}
func (s *sqlStore) inspect(ctx context.Context, filter string, value any, limit int) ([]Record, error) {
	q := s.bind("SELECT id,message_id,topic,status,attempt_count,failure_count,next_retry_at,COALESCE(last_error_code,''),created_at,updated_at,delivered_at FROM outbox_messages WHERE transport=? AND destination=? AND " + filter + " ORDER BY id LIMIT ?")
	rows, err := s.db.QueryContext(ctx, q, s.route.Transport, s.route.Destination, value, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var rs []Record
	for rows.Next() {
		var r Record
		if err := rows.Scan(&r.ID, &r.Message.ID, &r.Message.Topic, &r.Status, &r.Attempt, &r.Failures, &r.NextRetryAt, &r.LastErrorCode, &r.CreatedAt, &r.UpdatedAt, &r.DeliveredAt); err != nil {
			return nil, err
		}
		rs = append(rs, r)
	}
	return rs, rows.Err()
}
