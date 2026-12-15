// Package sqlstore binds placeholders in kit's static SQL statements.
package sqlstore

import (
	"github.com/lwbio/kit/transaction"
	"strconv"
	"strings"
)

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
