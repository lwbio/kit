package idem

import (
	"context"
	"errors"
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

type sqlExecutor struct {
	manager         transaction.Manager
	q               queries
	retentionMicros int64
}

// SQL binds an executor to the manager that owns the business transaction.
func SQL(manager transaction.Manager, opts ...Option) Executor {
	if manager == nil || (reflect.ValueOf(manager).Kind() == reflect.Pointer && reflect.ValueOf(manager).IsNil()) || manager.Dialect().Validate() != nil {
		panic("idem: invalid SQL manager")
	}
	return &sqlExecutor{
		manager:         manager,
		q:               statements(manager.Dialect()),
		retentionMicros: configure(false, opts).retention.Microseconds(),
	}
}

func (s *sqlExecutor) execute(ctx context.Context, request Request, fn callback) ([]byte, error) {
	var replay []byte
	var started bool
	err := s.manager.ExecTx(ctx, func(ctx context.Context) error {
		started = true
		data, err := s.check(ctx, request)
		if err != nil {
			return err
		}
		if data != nil {
			replay = data
			return nil
		}
		result, err := fn(ctx)
		if err != nil {
			return err
		}
		return s.save(ctx, request, result)
	})
	if errors.Is(err, transaction.ErrCommitFailed) || errors.Is(err, transaction.ErrRollbackFailed) {
		log.ErrorContext(ctx, "idempotency transaction outcome unknown", "request_id", request.ID, "err", err)
		return nil, ErrUnknown
	}
	if err != nil {
		if !started {
			return nil, sqlError(ctx, err)
		}
		return nil, err
	}
	return replay, nil
}

type queries struct{ reserve, read, reset, save string }

func statements(d transaction.Dialect) queries {
	now, expires := sqlstore.Now(d), sqlstore.AddMicros(d)
	conflict := mysql.ReserveConflict
	if d == transaction.PostgreSQL {
		conflict = postgres.ReserveConflict
	}
	return queries{
		reserve: sqlstore.Bind(d, `INSERT INTO idempotency_records(request_id,operation,fingerprint,expires_at)
 VALUES(?,?,?,`+expires+") "+conflict),
		read: sqlstore.Bind(d, `SELECT operation,fingerprint,result,expires_at<=`+now+`
 FROM idempotency_records WHERE request_id=? FOR UPDATE`),
		reset: sqlstore.Bind(d, `UPDATE idempotency_records SET operation=?,fingerprint=?,result=NULL,
 created_at=`+now+",expires_at="+expires+" WHERE request_id=?"),
		save: sqlstore.Bind(d, `UPDATE idempotency_records SET result=?,expires_at=`+expires+`
 WHERE request_id=? AND result IS NULL`),
	}
}

// Migrate creates the initial idempotency schema on the root pool.
func Migrate(ctx context.Context, manager transaction.Database) error {
	if manager == nil {
		return ErrInvalidArgument
	}
	return sqlstore.Migrate(ctx, manager, mysql.SchemaSQL, postgres.SchemaSQL)
}

func (s *sqlExecutor) check(ctx context.Context, request Request) ([]byte, error) {
	if _, err := s.manager.ExecContext(ctx, s.q.reserve, request.ID, request.Operation, request.Fingerprint, s.retentionMicros); err != nil {
		return nil, sqlError(ctx, err)
	}
	rows, err := s.manager.QueryContext(ctx, s.q.read, request.ID)
	if err != nil {
		return nil, sqlError(ctx, err)
	}
	defer rows.Close()
	if !rows.Next() {
		return nil, ErrUnavailable
	}
	var operation, fingerprint string
	var data []byte
	var expired bool
	if err := rows.Scan(&operation, &fingerprint, &data, &expired); err != nil {
		return nil, sqlError(ctx, err)
	}
	if err := rows.Close(); err != nil {
		return nil, sqlError(ctx, err)
	}
	if expired {
		_, err := s.manager.ExecContext(ctx, s.q.reset, request.Operation, request.Fingerprint, s.retentionMicros, request.ID)
		return nil, sqlError(ctx, err)
	}
	if operation != request.Operation || fingerprint != request.Fingerprint {
		return nil, ErrConflict
	}
	if data != nil && len(data) == 0 {
		return nil, ErrUnavailable
	}
	return data, nil
}

func (s *sqlExecutor) save(ctx context.Context, request Request, encoded []byte) error {
	// The callback may have outlived the reservation. Start retention at result persistence.
	res, err := s.manager.ExecContext(ctx, s.q.save, encoded, s.retentionMicros, request.ID)
	if err != nil {
		return sqlError(ctx, err)
	}
	// RowsAffected failures and missing reservations have the same RPC outcome.
	if sqlstore.OneRow(res, nil, ErrUnavailable) != nil {
		return ErrUnavailable
	}
	return nil
}

func cleanExpired(ctx context.Context, manager transaction.Database, cutoff time.Time) error {
	db, err := manager.SQLDB()
	if err != nil {
		return err
	}
	query := mysql.Clean
	if manager.Dialect() == transaction.PostgreSQL {
		query = sqlstore.Bind(transaction.PostgreSQL, postgres.Clean)
	}
	for {
		res, err := db.ExecContext(ctx, query, cutoff.UTC())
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
