// Package transaction defines the database contract shared by ORM adapters.
package transaction

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/lwbio/kit/transaction/internal/scope"
)

type Dialect string

const (
	MySQL      Dialect = "mysql"
	PostgreSQL Dialect = "postgres"
)

func (d Dialect) Validate() error {
	if d != MySQL && d != PostgreSQL {
		return fmt.Errorf("transaction: unsupported dialect %q", d)
	}
	return nil
}

type Transaction interface {
	ExecTx(context.Context, func(context.Context) error, ...Option) error
}
type Executor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// Database executes SQL on the active transaction. SQLDB returns the root
// pool for independent work such as migrations and background delivery.
type Database interface {
	Executor
	Dialect() Dialect
	SQLDB() (*sql.DB, error)
}

// Manager also owns the transaction boundary for callers such as idem.
type Manager interface {
	Transaction
	Database
}

var (
	ErrCommitFailed              = scope.CommitFailed
	ErrRollbackFailed            = scope.RollbackFailed
	ErrTransactionRequired       = scope.Required
	ErrTransactionConflict       = scope.Conflict
	ErrTransactionOptionConflict = scope.OptionConflict
	ErrRollbackOnly              = scope.RollbackOnly
)

type Options = scope.Options
type Option = scope.Option

func WithIsolation(level sql.IsolationLevel) Option { return func(o *Options) { o.Isolation = level } }
func WithReadOnly() Option                          { return func(o *Options) { o.ReadOnly = true } }
func InTx(ctx context.Context) bool                 { return scope.InTx(ctx) }

// AfterCommit registers a callback on the outermost transaction.
func AfterCommit(ctx context.Context, fn func()) error { return scope.AfterCommit(ctx, fn) }
