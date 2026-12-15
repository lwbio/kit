package gormtx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"

	"github.com/lwbio/kit/transaction"
	driverMysql "gorm.io/driver/mysql"
	"gorm.io/gorm"
	"sync/atomic"
	"testing"
)

type fakeDriver struct {
	committed, rolled atomic.Int32
	failCommit        bool
}
type fakeConn struct{ d *fakeDriver }
type fakeTx struct{ d *fakeDriver }

func (d *fakeDriver) Open(string) (driver.Conn, error)  { return &fakeConn{d}, nil }
func (c *fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (c *fakeConn) Close() error                        { return nil }
func (c *fakeConn) Begin() (driver.Tx, error)           { return &fakeTx{c.d}, nil }
func (c *fakeConn) ExecContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	if q == "fail" {
		return nil, errors.New("insert failed")
	}
	return driver.RowsAffected(1), nil
}
func (t *fakeTx) Commit() error {
	if t.d.failCommit {
		return errors.New("commit failed")
	}
	t.d.committed.Add(1)
	return nil
}
func (t *fakeTx) Rollback() error { t.d.rolled.Add(1); return nil }

type connector struct{ d *fakeDriver }

func (c connector) Connect(context.Context) (driver.Conn, error) { return c.d.Open("") }
func (c connector) Driver() driver.Driver                        { return c.d }
func manager(t *testing.T, db *sql.DB) *Manager {
	t.Helper()
	g, err := gorm.Open(driverMysql.New(driverMysql.Config{Conn: db, SkipInitializeWithVersion: true}))
	if err != nil {
		t.Fatal(err)
	}
	m, err := New(g)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestTxManager(t *testing.T) {
	for _, mode := range []string{"commit", "rollback", "nested", "foreign", "options", "sql-error", "commit-error"} {
		t.Run(mode, func(t *testing.T) {
			d := &fakeDriver{failCommit: mode == "commit-error"}
			db := sql.OpenDB(connector{d})
			defer db.Close()
			m := manager(t, db)
			var called int
			ctx := context.Background()
			if transaction.InTx(ctx) {
				t.Fatal("unexpected active transaction")
			}
			if _, err := m.ExecContext(ctx, "outside"); !errors.Is(err, transaction.ErrTransactionRequired) {
				t.Fatal(err)
			}
			var saved context.Context
			e := m.ExecTx(ctx, func(ctx context.Context) error {
				saved = ctx
				if err := transaction.AfterCommit(ctx, func() { panic("isolated hook") }); err != nil {
					return err
				}
				if e := transaction.AfterCommit(ctx, func() {
					if d.committed.Load() != 1 {
						t.Error("hook before commit")
					}
					called++
				}); e != nil {
					return e
				}
				if mode == "rollback" {
					return errors.New("rollback")
				}
				if mode == "nested" {
					_ = m.ExecTx(ctx, func(context.Context) error { return errors.New("inner error") })
				}
				if mode == "foreign" {
					if _, err := manager(t, db).QueryContext(ctx, "foreign"); !errors.Is(err, transaction.ErrTransactionConflict) {
						t.Fatal(err)
					}
					if !errors.Is(manager(t, db).DB(ctx).Error, transaction.ErrTransactionConflict) {
						t.Fatal("foreign transaction accepted")
					}
				}
				if mode == "options" {
					err := m.ExecTx(ctx, func(context.Context) error { return nil }, transaction.WithReadOnly())
					if !errors.Is(err, transaction.ErrTransactionOptionConflict) {
						t.Fatal(err)
					}
				}
				if mode == "commit" {
					return m.ExecTx(ctx, func(inner context.Context) error {
						if m.DB(inner).Statement.ConnPool != m.DB(ctx).Statement.ConnPool {
							t.Fatal("nested transaction opened a second connection")
						}
						return nil
					})
				}
				if mode == "sql-error" {
					_, err := m.ExecContext(ctx, "fail")
					return err
				}
				return nil
			})
			if mode == "commit" {
				if e != nil || called != 1 || d.committed.Load() != 1 {
					t.Fatal(e, called)
				}
			} else if e == nil || called != 0 || d.committed.Load() != 0 {
				t.Fatal(e, called)
			}
			if _, err := m.QueryContext(saved, "stale"); !errors.Is(err, transaction.ErrTransactionRequired) {
				t.Fatal(err)
			}
			if !errors.Is(m.DB(saved).Error, transaction.ErrTransactionRequired) {
				t.Fatal("stale context accepted")
			}
		})
	}
}
