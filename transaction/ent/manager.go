// Package enttx adapts generated Ent clients with the sql/execquery feature.
package enttx

import (
	"context"
	"database/sql"
	"errors"

	"github.com/lwbio/kit/transaction"
	"github.com/lwbio/kit/transaction/internal/scope"
)

type Tx[C any] interface {
	transaction.Executor
	Commit() error
	Rollback() error
	Client() C
}
type Manager[C comparable, T Tx[C]] struct {
	db      *sql.DB
	dialect transaction.Dialect
	client  C
	begin   func(context.Context, *sql.TxOptions) (T, error)
}

// New requires the same pool that backs the generated client.
func New[C comparable, T Tx[C]](db *sql.DB, d transaction.Dialect, client C, begin func(context.Context, *sql.TxOptions) (T, error)) (*Manager[C, T], error) {
	var zero C
	if db == nil || begin == nil || client == zero {
		return nil, errors.New("transaction: Ent client, pool and BeginTx required")
	}
	if err := d.Validate(); err != nil {
		return nil, err
	}
	return &Manager[C, T]{db, d, client, begin}, nil
}
func (m *Manager[C, T]) Dialect() transaction.Dialect { return m.dialect }
func (m *Manager[C, T]) SQLDB() (*sql.DB, error)      { return m.db, nil }
func (m *Manager[C, T]) ExecTx(ctx context.Context, fn func(context.Context) error, opts ...transaction.Option) error {
	return scope.Run(ctx, m, m.begin, fn, opts...)
}

func (m *Manager[C, T]) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return scope.ExecContext(ctx, m, query, args...)
}

func (m *Manager[C, T]) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return scope.QueryContext(ctx, m, query, args...)
}

// Client returns the generated transaction client or the root client outside a scope.
// A foreign or expired scope has no usable client.
func (m *Manager[C, T]) Client(ctx context.Context) C {
	tx, ok, err := scope.Lookup[T](ctx, m)
	if err != nil {
		var zero C
		return zero
	}
	if ok {
		return tx.Client()
	}
	return m.client
}
