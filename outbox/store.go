package outbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	driver "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/lwbio/kit/internal/sqlstore"
	"github.com/lwbio/kit/outbox/internal/mysql"
	"github.com/lwbio/kit/outbox/internal/postgres"
	"github.com/lwbio/kit/transaction"
	"go.opentelemetry.io/otel/trace"
)

type sqlStore struct {
	db                      *sql.DB
	manager                 transaction.Database
	route                   Route
	now, delay, wake, purge string
}

// Migrate creates the initial schema on the manager’s database.
func Migrate(ctx context.Context, tx transaction.Database) error {
	if tx == nil {
		return ErrInvalidConfig
	}
	if err := tx.Dialect().Validate(); err != nil {
		return err
	}
	db, err := tx.SQLDB()
	if err != nil {
		return err
	}
	schema := mysql.SchemaSQL
	if tx.Dialect() == transaction.PostgreSQL {
		schema = postgres.SchemaSQL
	}
	_, err = db.ExecContext(ctx, schema)
	return err
}

// NewStore binds every database operation to one route.
func NewStore(tx transaction.Database, route Route) (Store, error) {
	if tx == nil || !route.valid() {
		return nil, ErrInvalidConfig
	}
	if err := tx.Dialect().Validate(); err != nil {
		return nil, err
	}
	db, err := tx.SQLDB()
	if err != nil {
		return nil, err
	}
	s := &sqlStore{db: db, manager: tx, route: route}
	if tx.Dialect() == transaction.PostgreSQL {
		s.now, s.delay, s.wake, s.purge = postgres.Now, postgres.AddDelay, postgres.Wake, postgres.Purge
	} else {
		s.now, s.delay, s.wake, s.purge = mysql.Now, mysql.AddDelay, mysql.Wake, mysql.Purge
	}
	return s, nil
}
func (s *sqlStore) bind(query string) string { return sqlstore.Bind(s.manager.Dialect(), query) }

func (s *sqlStore) Append(ctx context.Context, msgs []Message, notify func()) error {
	if len(msgs) == 0 {
		return nil
	}
	var traceID any
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		traceID = sc.TraceID().String()
	}
	// One statement makes a batch atomic even if a caller handles the error.
	values := make([]string, len(msgs))
	args := make([]any, 0, len(msgs)*8)
	for i, m := range msgs {
		h, err := json.Marshal(m.Headers)
		if err != nil {
			return err
		}
		body := m.Body
		if body == nil {
			body = []byte{}
		}
		values[i] = "(?,?,?,?,?,?,?,?)"
		args = append(args, m.ID, traceID, s.route.Transport, s.route.Destination, m.Topic, m.ContentType, string(h), body)
	}
	query := "INSERT INTO outbox_messages (message_id,trace_id,transport,destination,topic,content_type,headers,body) VALUES " + strings.Join(values, ",")
	if _, err := s.manager.ExecContext(ctx, s.bind(query), args...); err != nil {
		var state interface{ SQLState() string }
		var duplicate *driver.MySQLError
		if (errors.As(err, &state) && state.SQLState() == "23505") || (errors.As(err, &duplicate) && duplicate.Number == 1062) {
			return errors.Join(ErrDuplicateMessage, err)
		}
		return err
	}
	return transaction.AfterCommit(ctx, notify)
}

func (s *sqlStore) Claim(ctx context.Context, r ClaimRequest) (ClaimResult, error) {
	var result ClaimResult
	if r.Limit <= 0 || r.LeaseDuration <= 0 || r.WorkerID == "" {
		return result, ErrInvalidConfig
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	query := s.bind(`SELECT id,message_id,topic,content_type,headers,body,attempt_count,failure_count,status
 FROM outbox_messages WHERE transport=? AND destination=? AND
 ((status=0 AND next_retry_at<=` + s.now + `) OR (status=1 AND locked_until<=` + s.now + `))
 ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED`)
	rows, err := tx.QueryContext(ctx, query, s.route.Transport, s.route.Destination, r.Limit)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		var rec Record
		var h []byte
		m := &rec.Message
		if err := rows.Scan(&rec.ID, &m.ID, &m.Topic, &m.ContentType, &h, &m.Body, &rec.Attempt, &rec.Failures, &rec.Status); err != nil {
			return ClaimResult{}, err
		}
		if len(h) > 0 {
			if err := json.Unmarshal(h, &m.Headers); err != nil {
				return ClaimResult{}, err
			}
		}
		rec.Recovered = rec.Status == StatusProcessing
		rec.Status = StatusProcessing
		rec.Attempt++
		rec.LockToken = uuid.NewString()
		rec.LockedBy = r.WorkerID
		result.Records = append(result.Records, rec)
	}
	if err = rows.Err(); err != nil {
		return ClaimResult{}, err
	}
	claim := s.bind(`UPDATE outbox_messages SET status=1,attempt_count=attempt_count+1,locked_by=?,lock_token=?,locked_until=` + s.delay + ",updated_at=" + s.now + " WHERE id=?")
	for _, v := range result.Records {
		if _, err = tx.ExecContext(ctx, claim, v.LockedBy, v.LockToken, r.LeaseDuration.Microseconds(), v.ID); err != nil {
			return ClaimResult{}, err
		}
	}
	var micros sql.NullInt64
	wake := s.bind("SELECT " + s.wake + " FROM outbox_messages WHERE transport=? AND destination=? AND status IN (0,1)")
	if err = tx.QueryRowContext(ctx, wake, s.route.Transport, s.route.Destination).Scan(&micros); err != nil {
		return ClaimResult{}, err
	}
	if micros.Valid {
		next := time.Now().Add(time.Duration(micros.Int64) * time.Microsecond)
		result.NextWakeAt = &next
	}
	if err = tx.Commit(); err != nil {
		return ClaimResult{}, err
	}
	return result, nil
}
func (s *sqlStore) Complete(ctx context.Context, r CompleteRequest) error {
	var status Status
	delivered := "NULL"
	switch r.Outcome {
	case OutcomeDelivered:
		status = StatusDelivered
		delivered = s.now
	case OutcomeRetry:
		status = StatusPending
	case OutcomeDead:
		status = StatusDead
	default:
		return ErrInvalidConfig
	}
	if r.RetryAfter < 0 {
		return ErrInvalidConfig
	}
	query := s.bind(`UPDATE outbox_messages SET status=?,failure_count=failure_count+?,next_retry_at=` + s.delay +
		",delivered_at=" + delivered + ",updated_at=" + s.now + `,last_error_code=?,last_error=?,locked_by=NULL,lock_token=NULL,locked_until=NULL
 WHERE transport=? AND destination=? AND id=? AND status=1 AND lock_token=? AND locked_until>` + s.now)
	code, msg := []rune(r.ErrorCode), []rune(strings.ReplaceAll(r.ErrorMessage, "\x00", ""))
	res, err := s.db.ExecContext(ctx, query, status, r.FailureDelta, r.RetryAfter.Microseconds(), string(code[:min(len(code), 64)]), string(msg[:min(len(msg), 16000)]), s.route.Transport, s.route.Destination, r.RecordID, r.LockToken)
	return oneRow(res, err, ErrLeaseLost)
}
func oneRow(res sql.Result, err, missing error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n != 1 {
		return missing
	}
	return err
}
func (s *sqlStore) Purge(ctx context.Context, retention time.Duration, limit int) (int64, error) {
	if retention <= 0 || limit <= 0 {
		return 0, ErrInvalidConfig
	}
	res, err := s.db.ExecContext(ctx, s.bind(s.purge), s.route.Transport, s.route.Destination, -retention.Microseconds(), limit)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
func (s *sqlStore) Requeue(ctx context.Context, id string) error {
	query := s.bind("UPDATE outbox_messages SET status=0,failure_count=0,next_retry_at=" + s.now + ",updated_at=" + s.now + `,
 locked_by=NULL,lock_token=NULL,locked_until=NULL,last_error_code=NULL,last_error=NULL
 WHERE transport=? AND destination=? AND message_id=? AND status=3`)
	res, err := s.db.ExecContext(ctx, query, s.route.Transport, s.route.Destination, id)
	return oneRow(res, err, ErrNotFound)
}
