// Package sqlstore shares SQL dialect helpers for kit-owned statements.
package sqlstore

import (
	"context"
	"database/sql"
	"strconv"
	"strings"

	"github.com/lwbio/kit/transaction"
)

// Bind numbers placeholders in static SQL where every question mark is a parameter.
func Bind(d transaction.Dialect, query string) string {
	if d != transaction.PostgreSQL {
		return query
	}
	var buf strings.Builder
	n := 1
	for {
		part, rest, ok := strings.Cut(query, "?")
		buf.WriteString(part)
		if !ok {
			return buf.String()
		}
		buf.WriteByte('$')
		buf.WriteString(strconv.Itoa(n))
		query = rest
		n++
	}
}

// Now uses the database clock for deadlines.
func Now(d transaction.Dialect) string {
	if d == transaction.PostgreSQL {
		return "statement_timestamp()"
	}
	return "UTC_TIMESTAMP(3)"
}

// AddMicros offsets Now by one signed microsecond parameter. Bind the complete query.
func AddMicros(d transaction.Dialect) string {
	if d == transaction.PostgreSQL {
		return Now(d) + " + ? * INTERVAL '1 microsecond'"
	}
	return "TIMESTAMPADD(MICROSECOND,?," + Now(d) + ")"
}

// Migrate executes the initial schema on the root pool of a non-nil database.
func Migrate(ctx context.Context, db transaction.Database, mysqlSchema, postgresSchema string) error {
	d := db.Dialect()
	if err := d.Validate(); err != nil {
		return err
	}
	pool, err := db.SQLDB()
	if err != nil {
		return err
	}
	schema := mysqlSchema
	if d == transaction.PostgreSQL {
		schema = postgresSchema
	}
	_, err = pool.ExecContext(ctx, schema)
	return err
}

// OneRow preserves driver errors and returns mismatch for any count other than one.
func OneRow(result sql.Result, err, mismatch error) error {
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return mismatch
	}
	return nil
}
