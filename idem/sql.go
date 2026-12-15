package idem

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"reflect"
	"time"

	"github.com/go-kratos/kratos/v3/log"
	"github.com/lwbio/kit/idem/internal/mysql"
	"github.com/lwbio/kit/idem/internal/postgres"
	"github.com/lwbio/kit/internal/sqlstore"
	"github.com/lwbio/kit/transaction"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
)

// ExecTransaction uses the SQL identity supplied by Server(nil) by default.
// Use one outer transaction per command. Replay results are available after commit.
func ExecTransaction(ctx context.Context, manager transaction.Manager, fn func(context.Context) error, opts ...TxOption) (err error) {
	if manager == nil || transaction.InTx(ctx) {
		return ErrUnavailable
	}
	callback := fn
	fn = func(ctx context.Context) error {
		err := callback(ctx)
		if stderrors.Is(err, ErrIdempotencyReplayed) {
			return ErrUnavailable
		}
		return err
	}
	options := TxOptions{Retention: requestRetention}
	if rc := requestContextFrom(ctx); rc.transactional {
		options.Request = rc.Request
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}
	if options.Request == (Request{}) {
		return manager.ExecTx(ctx, fn)
	}
	request := options.Request
	defer observeSQLRequest(ctx, request, &err)
	if options.Retention < time.Millisecond || request.ID == "" || request.Operation == "" || request.Fingerprint == "" {
		return ErrInvalidArgument
	}
	var replayTarget any
	if options.Result != nil {
		value := reflect.ValueOf(options.Result)
		if value.Kind() != reflect.Pointer || value.IsNil() {
			return ErrInvalidArgument
		}
		replayTarget = reflect.New(value.Elem().Type()).Interface()
	}
	queries := statements(manager.Dialect())
	var replay bool
	err = manager.ExecTx(ctx, func(ctx context.Context) error {
		records := requestRepo{manager, queries, manager.Dialect(), options.Retention.Microseconds()}
		var err error
		replay, err = records.Check(ctx, request, replayTarget)
		if err != nil || replay {
			return err
		}
		if err := fn(ctx); err != nil {
			return err
		}
		return records.Save(ctx, request, options.Result)
	})
	if err != nil {
		return err
	}
	if replay {
		if options.Result != nil {
			reflect.ValueOf(options.Result).Elem().Set(reflect.ValueOf(replayTarget).Elem())
		}
		return ErrIdempotencyReplayed
	}
	return nil
}

type queries struct{ schema, reserve, read, reset, clean string }

func statements(d transaction.Dialect) queries {
	if d == transaction.PostgreSQL {
		return queries{postgres.Schema, postgres.Reserve, postgres.Read, postgres.Reset, postgres.Clean}
	}
	return queries{mysql.Schema, mysql.Reserve, mysql.Read, mysql.Reset, mysql.Clean}
}

type requestRepo struct {
	tx              transaction.Executor
	q               queries
	dialect         transaction.Dialect
	retentionMicros int64
}

func Migrate(ctx context.Context, manager transaction.Database) error {
	if manager == nil {
		return ErrInvalidArgument
	}
	if err := manager.Dialect().Validate(); err != nil {
		return err
	}
	db, err := manager.SQLDB()
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, statements(manager.Dialect()).schema)
	return err
}

func (r *requestRepo) Check(ctx context.Context, request Request, result any) (bool, error) {
	if _, err := r.tx.ExecContext(ctx, r.q.reserve, request.ID, request.Operation, request.Fingerprint, r.retentionMicros); err != nil {
		return false, sqlError(ctx, err)
	}
	rows, err := r.tx.QueryContext(ctx, r.q.read, request.ID)
	if err != nil {
		return false, sqlError(ctx, err)
	}
	defer rows.Close()
	if !rows.Next() {
		return false, ErrUnavailable
	}
	var operation, fingerprint string
	var data []byte
	var expired bool
	if err := rows.Scan(&operation, &fingerprint, &data, &expired); err != nil {
		return false, sqlError(ctx, err)
	}
	if err := rows.Close(); err != nil {
		return false, sqlError(ctx, err)
	}
	if expired {
		_, err := r.tx.ExecContext(ctx, r.q.reset, request.Operation, request.Fingerprint, r.retentionMicros, request.ID)
		return false, sqlError(ctx, err)
	}
	if operation != request.Operation || fingerprint != request.Fingerprint {
		return false, ErrConflict
	}
	if len(data) == 0 {
		return false, nil
	}
	var saved requestResult
	if err := json.Unmarshal(data, &saved); err != nil {
		return false, sqlError(ctx, err)
	}
	if saved.Version != 1 {
		return false, ErrUnavailable
	}
	if result != nil {
		if len(saved.Value) == 0 || string(saved.Value) == "null" {
			return false, ErrUnavailable
		}
		if err := json.Unmarshal(saved.Value, result); err != nil {
			return false, sqlError(ctx, err)
		}
	}
	return true, nil
}

// requestResult distinguishes a committed success without a body from a reservation.
type requestResult struct {
	Version int             `json:"version"`
	Value   json.RawMessage `json:"value,omitempty"`
}

func (r *requestRepo) Save(ctx context.Context, request Request, result any) error {
	saved := requestResult{Version: 1}
	if result != nil {
		value, err := json.Marshal(result)
		if err != nil {
			return sqlError(ctx, err)
		}
		if string(value) == "null" {
			return ErrUnavailable
		}
		saved.Value = value
	}
	encoded, err := json.Marshal(saved)
	if err != nil {
		return sqlError(ctx, err)
	}
	query := sqlstore.Bind(r.dialect, "UPDATE idempotency_records SET result=? WHERE request_id=? AND result IS NULL")
	res, err := r.tx.ExecContext(ctx, query, encoded, request.ID)
	if err != nil {
		return sqlError(ctx, err)
	}
	n, err := res.RowsAffected()
	if err != nil || n != 1 {
		return ErrUnavailable
	}
	return nil
}

func cleanExpired(ctx context.Context, manager transaction.Database, cutoff time.Time) error {
	db, err := manager.SQLDB()
	if err != nil {
		return err
	}
	for {
		res, err := db.ExecContext(ctx, statements(manager.Dialect()).clean, cutoff.UTC())
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil || n < 500 {
			return err
		}
	}
}

// CleanExpired removes records expired at cutoff. Callers own scheduling.
func CleanExpired(ctx context.Context, db transaction.Database, cutoff time.Time) error {
	ctx, span := otel.Tracer("github.com/lwbio/kit/idem").Start(ctx, "mutation.cleanup")
	start := time.Now()
	err := cleanExpired(ctx, db, cutoff)
	outcome := "success"
	if err != nil {
		outcome = "error"
		span.RecordError(err)
		span.SetStatus(codes.Error, "cleanup failed")
	}
	duration, _ := otel.Meter("github.com/lwbio/kit/idem").Float64Histogram("mutation.cleanup.duration", metric.WithUnit("s"))
	duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attribute.String("outcome", outcome)))
	if err == nil {
		lastSuccess, _ := otel.Meter("github.com/lwbio/kit/idem").Int64Gauge("mutation.cleanup.last_success", metric.WithUnit("s"))
		lastSuccess.Record(ctx, time.Now().Unix())
		log.InfoContext(ctx, "mutation cleanup finished", "duration", time.Since(start))
	} else {
		log.ErrorContext(ctx, "mutation cleanup failed", "duration", time.Since(start), "err", err)
	}
	span.End()
	return sqlError(ctx, err)
}

func sqlError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	log.ErrorContext(ctx, "SQL idempotency storage failed", "err", err)
	return ErrUnavailable
}

func observeSQLRequest(ctx context.Context, request Request, err *error) {
	outcome := "executed"
	switch {
	case stderrors.Is(*err, ErrIdempotencyReplayed):
		outcome = "replay"
	case stderrors.Is(*err, ErrConflict):
		outcome = "conflict"
	case *err != nil:
		outcome = "error"
	}
	count, _ := otel.Meter("github.com/lwbio/kit/idem").Int64Counter("mutation.requests")
	count.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", request.Operation), attribute.String("outcome", outcome)))
}
