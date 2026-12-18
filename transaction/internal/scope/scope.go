// Package scope owns the transaction lifetime shared by all adapters.
package scope

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"sync"
)

var (
	CommitFailed   = errors.New("transaction: commit failed")
	RollbackFailed = errors.New("transaction: rollback failed")
	Required       = errors.New("transaction: active transaction required")
	Conflict       = errors.New("transaction: different manager")
	OptionConflict = errors.New("transaction: incompatible nested options")
	RollbackOnly   = errors.New("transaction: marked for rollback")
)

type Options struct {
	Isolation sql.IsolationLevel
	ReadOnly  bool
}
type Option func(*Options)
type key struct{}
type state struct {
	owner            any
	tx               any
	options          Options
	mu               sync.Mutex
	active, rollback bool
	hooks            []func()
}

func current(ctx context.Context) *state { s, _ := ctx.Value(key{}).(*state); return s }
func InTx(ctx context.Context) bool {
	s := current(ctx)
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active
}
func AfterCommit(ctx context.Context, fn func()) error {
	s := current(ctx)
	if s == nil {
		return Required
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active {
		return Required
	}
	if fn != nil {
		s.hooks = append(s.hooks, fn)
	}
	return nil
}

// Lookup distinguishes an absent scope from a stale or foreign one.
func Lookup[T any](ctx context.Context, owner any) (T, bool, error) {
	var zero T
	s := current(ctx)
	if s == nil {
		return zero, false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active {
		return zero, false, Required
	}
	if s.owner != owner {
		s.rollback = true
		return zero, false, Conflict
	}
	return s.tx.(T), true, nil
}

func activeTx(ctx context.Context, owner any) (Tx, error) {
	tx, ok, err := Lookup[Tx](ctx, owner)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, Required
	}
	return tx, nil
}

func ExecContext(ctx context.Context, owner any, query string, args ...any) (sql.Result, error) {
	tx, err := activeTx(ctx, owner)
	if err != nil {
		return nil, err
	}
	return tx.ExecContext(ctx, query, args...)
}

func QueryContext(ctx context.Context, owner any, query string, args ...any) (*sql.Rows, error) {
	tx, err := activeTx(ctx, owner)
	if err != nil {
		return nil, err
	}
	return tx.QueryContext(ctx, query, args...)
}

type Tx interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	Commit() error
	Rollback() error
}

func Run[T Tx](ctx context.Context, owner any, begin func(context.Context, *sql.TxOptions) (T, error), fn func(context.Context) error, opts ...Option) (err error) {
	var o Options
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if _, ok, err := Lookup[T](ctx, owner); err != nil {
		return err
	} else if ok {
		return current(ctx).join(ctx, fn, o)
	}
	tx, err := begin(ctx, &sql.TxOptions{Isolation: o.Isolation, ReadOnly: o.ReadOnly})
	if err != nil {
		return err
	}
	s := &state{owner: owner, tx: tx, options: o, active: true}
	finished := false
	defer func() {
		if !finished {
			s.close()
			if cause := tx.Rollback(); cause != nil && !errors.Is(cause, sql.ErrTxDone) {
				err = errors.Join(err, RollbackFailed, cause)
			}
		}
	}()
	err = fn(context.WithValue(ctx, key{}, s))
	rollback := s.close()
	if err != nil {
		return err
	}
	if rollback {
		return RollbackOnly
	}
	if err = tx.Commit(); err != nil {
		return errors.Join(CommitFailed, err)
	}
	finished = true
	for _, hook := range s.hooks {
		runHook(hook)
	}
	return nil
}

func (s *state) close() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active = false
	return s.rollback
}
func (s *state) join(ctx context.Context, fn func(context.Context) error, o Options) error {
	success := false
	defer func() {
		if !success {
			s.mu.Lock()
			s.rollback = true
			s.mu.Unlock()
		}
	}()
	if (o.Isolation != sql.LevelDefault && o.Isolation != s.options.Isolation) || (o.ReadOnly && !s.options.ReadOnly) {
		return OptionConflict
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err := fn(ctx)
	success = err == nil
	return err
}

func runHook(fn func()) {
	defer func() {
		if value := recover(); value != nil {
			slog.Error("transaction after-commit callback panicked", "panic", value)
		}
	}()
	fn()
}
