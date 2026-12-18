package sqlstore

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/lwbio/kit/transaction"
)

func TestExpressions(t *testing.T) {
	for _, tc := range []struct {
		d    transaction.Dialect
		want string
	}{
		{transaction.MySQL, "SELECT ?,UTC_TIMESTAMP(3),TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(3)),?"},
		{transaction.PostgreSQL, "SELECT $1,statement_timestamp(),statement_timestamp() + $2 * INTERVAL '1 microsecond',$3"},
	} {
		t.Run(string(tc.d), func(t *testing.T) {
			query := "SELECT ?," + Now(tc.d) + "," + AddMicros(tc.d) + ",?"
			if got := Bind(tc.d, query); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
	if got := Bind(transaction.PostgreSQL, "(?,?,?,?,?),(?,?,?,?,?)"); got != "($1,$2,$3,$4,$5),($6,$7,$8,$9,$10)" {
		t.Fatal(got)
	}
}

func TestOneRow(t *testing.T) {
	mismatch := errors.New("wrong count")
	failure := errors.New("exec failed")
	if err := OneRow(nil, failure, mismatch); err != failure {
		t.Fatal(err)
	}
	for _, n := range []driver.RowsAffected{0, 1, 2} {
		err := OneRow(n, nil, mismatch)
		if n == 1 && err != nil || n != 1 && err != mismatch {
			t.Fatalf("count=%d err=%v", n, err)
		}
	}
	if err := OneRow(driver.ResultNoRows, nil, mismatch); err == nil || err == mismatch {
		t.Fatalf("lost RowsAffected error: %v", err)
	}
}

type unavailableDB struct {
	transaction.Database
	dialect transaction.Dialect
	cause   error
}

func (db unavailableDB) Dialect() transaction.Dialect { return db.dialect }
func (db unavailableDB) SQLDB() (*sql.DB, error)      { return nil, db.cause }

func TestMigrateChecksDialectBeforePool(t *testing.T) {
	db := unavailableDB{cause: errors.New("pool unavailable")}
	if err := Migrate(t.Context(), db, "", ""); err == nil || err == db.cause {
		t.Fatalf("unexpected dialect error: %v", err)
	}
	db.dialect = transaction.MySQL
	if err := Migrate(t.Context(), db, "", ""); err != db.cause {
		t.Fatalf("lost pool error: %v", err)
	}
}
