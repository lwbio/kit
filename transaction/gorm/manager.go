// Package gormtx adapts a GORM pool to transaction.Manager.
package gormtx

import (
	"context"
	"database/sql"
	"errors"

	"github.com/lwbio/kit/transaction"
	"github.com/lwbio/kit/transaction/internal/scope"
	"gorm.io/gorm"
)

type Manager struct{ db *gorm.DB }
type handle struct {
	transaction.Executor
	db *gorm.DB
}

func (t handle) Commit() error   { return t.db.Commit().Error }
func (t handle) Rollback() error { return t.db.Rollback().Error }

func New(db *gorm.DB) (*Manager, error) {
	if db == nil || db.Config == nil || db.Dialector == nil || db.Statement == nil {
		return nil, errors.New("transaction: GORM pool required")
	}
	if _, ok := db.Statement.ConnPool.(gorm.TxCommitter); ok {
		return nil, errors.New("transaction: expected root GORM pool")
	}
	m := &Manager{db: db}
	if err := m.Dialect().Validate(); err != nil {
		return nil, err
	}
	if _, err := db.DB(); err != nil {
		return nil, err
	}
	return m, nil
}
func (m *Manager) Dialect() transaction.Dialect { return transaction.Dialect(m.db.Dialector.Name()) }
func (m *Manager) SQLDB() (*sql.DB, error)      { return m.db.DB() }
func (m *Manager) ExecTx(ctx context.Context, fn func(context.Context) error, opts ...transaction.Option) error {
	return scope.Run(ctx, m, func(ctx context.Context, o *sql.TxOptions) (handle, error) {
		db := m.db.WithContext(ctx).Begin(o)
		return handle{Executor: db.Statement.ConnPool, db: db}, db.Error
	}, fn, opts...)
}
func (m *Manager) DB(ctx context.Context) *gorm.DB {
	tx, ok, err := scope.Lookup[handle](ctx, m)
	if ok {
		return tx.db.WithContext(ctx)
	}
	db := m.db.WithContext(ctx)
	if err != nil {
		db.AddError(err)
	}
	return db
}

func (m *Manager) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return scope.ExecContext(ctx, m, query, args...)
}

func (m *Manager) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return scope.QueryContext(ctx, m, query, args...)
}
