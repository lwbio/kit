package idem

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/lwbio/kit/internal/sqlstore"
	"github.com/lwbio/kit/transaction"
	sqltx "github.com/lwbio/kit/transaction/sql"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestSQL(t *testing.T) {
	dsn := os.Getenv("PUBSUB_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set PUBSUB_TEST_MYSQL_DSN")
	}
	testSQL(t, "mysql", dsn, transaction.MySQL)
}

func testSQL(t *testing.T, driver, dsn string, dialect transaction.Dialect) {
	db, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	m, err := sqltx.New(db, dialect)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := Migrate(ctx, m); err != nil {
		t.Fatal(err)
	}
	t.Run("expire-reset-clean", func(t *testing.T) {
		if err := Migrate(ctx, m); err != nil {
			t.Fatal(err)
		}
		executor := SQL(m)
		r := request()
		calls := 0
		run := func(want int, replayed bool) {
			t.Helper()
			v, got, err := Do(WithRequest(ctx, r), executor, func(context.Context) (int, error) { calls++; return calls, nil })
			if err != nil || got != replayed || v != want {
				t.Fatalf("result=%d replay=%v err=%v", v, got, err)
			}
		}
		cutoff := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
		expire := func() {
			t.Helper()
			query := sqlstore.Bind(dialect, "UPDATE idempotency_records SET expires_at=? WHERE request_id=?")
			if _, err := db.ExecContext(ctx, query, cutoff, r.ID); err != nil {
				t.Fatal(err)
			}
		}
		run(1, false)
		expire()
		r.Operation, r.Fingerprint = "new-operation", "new-fingerprint"
		run(2, false)
		if err := CleanExpired(ctx, m, cutoff); err != nil {
			t.Fatal(err)
		}
		run(2, true)
		expire()
		if err := CleanExpired(ctx, m, cutoff); err != nil {
			t.Fatal(err)
		}
		var count int
		if err := db.QueryRowContext(ctx, sqlstore.Bind(dialect, "SELECT COUNT(*) FROM idempotency_records WHERE request_id=?"), r.ID).Scan(&count); err != nil || count != 0 {
			t.Fatalf("remaining=%d err=%v", count, err)
		}
	})
	t.Run("redis-before-rollback", func(t *testing.T) {
		addr := os.Getenv("TEST_REDIS_ADDR")
		if addr == "" {
			t.Skip("set TEST_REDIS_ADDR")
		}
		client := redis.NewClient(&redis.Options{Addr: addr})
		defer client.Close()
		abort := errors.New("abort outer transaction")
		err := m.ExecTx(WithRequest(ctx, request()), func(ctx context.Context) error {
			_, _, err := Do(ctx, Redis(client), func(context.Context) (int, error) { t.Error("Redis published before outer commit"); return 1, nil })
			if !errors.Is(err, ErrInTransaction) {
				t.Errorf("got %v", err)
			}
			return abort
		})
		if !errors.Is(err, abort) {
			t.Fatal(err)
		}
	})
	t.Run("slow-command", func(t *testing.T) {
		slow := SQL(m, WithRetention(150*time.Millisecond))
		id := request()
		fn := func(context.Context) (int, error) { time.Sleep(200 * time.Millisecond); return 42, nil }
		if _, _, err := Do(WithRequest(ctx, id), slow, fn); err != nil {
			t.Fatal(err)
		}
		if _, replay, err := Do(WithRequest(ctx, id), slow, fn); !replay || err != nil {
			t.Fatalf("immediate retry: replay=%v err=%v", replay, err)
		}
	})
	e := SQL(m)
	t.Run("aborted-command", func(t *testing.T) {
		r := request()
		attempt := func() context.Context { return WithRequest(ctx, r) }
		func() {
			defer func() {
				if recover() != "abort" {
					t.Fatal("lost panic")
				}
			}()
			Do(attempt(), e, func(context.Context) (int, error) { panic("abort") })
		}()
		_, replayed, err := Do(attempt(), e, func(ctx context.Context) (int, error) {
			_ = m.ExecTx(ctx, func(context.Context) error { return errors.New("inner failure") })
			return 42, nil
		})
		if replayed || !errors.Is(err, transaction.ErrRollbackOnly) {
			t.Fatal(replayed, err)
		}
		if _, replayed, err := Do(attempt(), e, func(context.Context) (chan int, error) { return make(chan int), nil }); replayed || !errors.Is(err, ErrUnavailable) {
			t.Fatal(replayed, err)
		}
		for _, want := range []bool{false, true} {
			v, replay, err := Do(attempt(), e, func(context.Context) (int, error) { return 42, nil })
			if err != nil || replay != want || v != 42 {
				t.Fatal(v, replay, err)
			}
		}
	})
	r := request()
	attempt := func() context.Context { return WithRequest(ctx, r) }
	business := errors.New("rejected")
	_, _, err = Do(attempt(), e, func(context.Context) (int, error) { return 1, business })
	if err != business {
		t.Fatal(err)
	}
	var calls atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	fn := func(ctx context.Context) (*emptypb.Empty, error) {
		if !transaction.InTx(ctx) {
			t.Error("missing transaction")
		}
		if calls.Add(1) == 1 {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return &emptypb.Empty{}, nil
	}
	done := make(chan bool, 2)
	run := func() {
		v, replayed, err := Do(attempt(), e, fn)
		if err != nil || v == nil {
			t.Errorf("value=%v err=%v", v, err)
		}
		done <- replayed
	}
	go run()
	select {
	case <-started:
	case <-done:
		t.Fatal("did not execute")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	go run()
	close(release)
	if <-done == <-done || calls.Load() != 1 {
		t.Fatal("expected a single execution and replay")
	}
	if _, replayed, err := Do(attempt(), e, func(context.Context) (int, error) { t.Fatal("wrong type executed"); return 0, nil }); replayed || !errors.Is(err, ErrUnavailable) {
		t.Fatal(replayed, err)
	}
	r.Fingerprint = "conflict"
	if _, _, err := Do(attempt(), e, fn); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if err := m.ExecTx(attempt(), func(ctx context.Context) error {
		_, _, err := Do(ctx, e, fn)
		if !errors.Is(err, ErrInTransaction) {
			t.Errorf("nested transaction: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

type failedManager struct {
	transaction.Manager
	cause error
}

func (f failedManager) Dialect() transaction.Dialect { return transaction.MySQL }
func (f failedManager) ExecTx(context.Context, func(context.Context) error, ...transaction.Option) error {
	return f.cause
}

func TestSQLFailureOutcome(t *testing.T) {
	for _, tc := range []struct{ cause, want error }{
		{transaction.ErrCommitFailed, ErrUnknown},
		{transaction.ErrRollbackFailed, ErrUnknown},
		{errors.New("cannot begin"), ErrUnavailable},
	} {
		e := SQL(failedManager{cause: tc.cause})
		v, replayed, err := Do(WithRequest(t.Context(), request()), e, func(context.Context) (int, error) { t.Fatal("unexpected execution"); return 1, nil })
		if v != 0 || replayed || !errors.Is(err, tc.want) {
			t.Fatal(v, replayed, err)
		}
	}
}
