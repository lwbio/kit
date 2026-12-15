// Package sqltx adapts a database/sql pool to transaction.Manager.
package sqltx

import (
	"context"
	"database/sql"
	"errors"

	"github.com/lwbio/kit/transaction"
	"github.com/lwbio/kit/transaction/internal/scope"
)

type Manager struct {
	db      *sql.DB
	dialect transaction.Dialect
}

func New(db *sql.DB, d transaction.Dialect) (*Manager, error) {
	if db == nil {
		return nil, errors.New("transaction: SQL pool required")
	}
	if err := d.Validate(); err != nil {
		return nil, err
	}
	return &Manager{db, d}, nil
}
func (m *Manager) Dialect() transaction.Dialect { return m.dialect }
func (m *Manager) SQLDB() (*sql.DB, error)      { return m.db, nil }
func (m *Manager) ExecTx(ctx context.Context, fn func(context.Context) error, opts ...transaction.Option) error {
	return scope.Run(ctx, m, m.db.BeginTx, fn, opts...)
}

func (m *Manager) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return scope.ExecContext(ctx, m, query, args...)
}

func (m *Manager) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return scope.QueryContext(ctx, m, query, args...)
}
