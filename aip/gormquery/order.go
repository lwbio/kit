package gormquery

import (
	"fmt"

	"github.com/go-kratos/kratos/v3/errors"
	"go.einride.tech/aip/ordering"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// OrderBy applies exactly the supplied order. Identifiers must be known columns.
func OrderBy[T any](order ordering.OrderBy) func(*gorm.DB) *gorm.DB {
	return func(db *gorm.DB) *gorm.DB {
		if len(order.Fields) == 0 {
			return db
		}
		m, err := modelFor[T](db)
		if err != nil {
			db.AddError(err)
			return db
		}
		if _, ok := db.Statement.Clauses["ORDER BY"]; ok {
			db.AddError(fmt.Errorf("conflicting ORDER BY clause"))
			return db
		}
		columns := make([]clause.OrderByColumn, 0, len(order.Fields))
		for _, f := range order.Fields {
			col, ok := m.columns[f.Path].(clause.Column)
			if !ok {
				db.AddError(errors.BadRequest("INVALID_LIST_ARGUMENT", "order_by: unsupported field "+f.Path))
				return db
			}
			columns = append(columns, clause.OrderByColumn{Column: col, Desc: f.Desc})
		}
		return db.Clauses(clause.OrderBy{Columns: columns})
	}
}
