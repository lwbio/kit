package scope

import (
	"context"
	"database/sql"
	"errors"
	"testing"
)

type failingTx struct {
	Tx
	commit, rollback error
}

func (f failingTx) Commit() error   { return f.commit }
func (f failingTx) Rollback() error { return f.rollback }

func TestFailureStage(t *testing.T) {
	cause, business := errors.New("driver"), errors.New("business")
	for _, tc := range []struct{ commit, rollback, fn, stage error }{
		{cause, sql.ErrTxDone, nil, CommitFailed},
		{nil, cause, business, RollbackFailed},
	} {
		err := Run(t.Context(), "test", func(context.Context, *sql.TxOptions) (failingTx, error) {
			return failingTx{commit: tc.commit, rollback: tc.rollback}, nil
		}, func(context.Context) error { return tc.fn })
		if !errors.Is(err, tc.stage) || !errors.Is(err, cause) || (tc.fn != nil && !errors.Is(err, tc.fn)) {
			t.Fatal(err)
		}
	}
}
