package gormquery

import (
	"fmt"

	"github.com/go-kratos/kratos/v3/errors"
	"github.com/lwbio/kit/aip/filtering"
	expr "google.golang.org/genproto/googleapis/api/expr/v1alpha1"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Filter applies a client and/or server expression using mapped columns and bound values.
func Filter[T any](f *expr.Expr) func(*gorm.DB) *gorm.DB {
	return func(db *gorm.DB) *gorm.DB {
		if f == nil {
			return db
		}
		m, err := modelFor[T](db)
		if err != nil {
			db.AddError(err)
			return db
		}
		condition, err := Parse(f, m.types, m.columns)
		if err != nil {
			db.AddError(errors.BadRequest("INVALID_LIST_ARGUMENT", err.Error()))
			return db
		}
		return db.Where(condition)
	}
}

// Parse builds a WHERE expression. Fields and columns are trusted application
// configuration; filter literals are always bound parameters.
func Parse(f *expr.Expr, fields map[string]string, columns map[string]any) (clause.Expression, error) {
	for name := range fields {
		if columns[name] == nil {
			return nil, fmt.Errorf("missing filter column %q", name)
		}
	}
	predicate, err := filtering.Compile(f, fields)
	if err != nil {
		return nil, err
	}
	return expression(predicate, columns), nil
}

// GORM quotes field references and binds literal values. No user SQL is interpolated.
func expression(p *filtering.Predicate, columns map[string]any) clause.Expression {
	switch p.Op {
	case "true":
		return clause.Expr{SQL: "TRUE"}
	case "and", "or", "not":
		children := make([]clause.Expression, 0, len(p.Children))
		for _, c := range p.Children {
			children = append(children, expression(c, columns))
		}
		switch p.Op {
		case "and":
			return clause.And(children...)
		case "or":
			return clause.Or(children...)
		default:
			// clause.Not flattens an AND and can join a nested OR to its
			// siblings with OR. Negate the complete child expression instead.
			return clause.Expr{SQL: "NOT (?)", Vars: []any{children[0]}}
		}
	}
	operand := func(o filtering.Operand) any {
		if o.Field != "" {
			return columns[o.Field]
		}
		return o.Value
	}
	if p.Op == "contains" {
		return clause.Expr{SQL: "INSTR(?, ?) > 0", Vars: []any{operand(p.Left), p.Right.Value}}
	}
	return clause.Expr{SQL: "? " + p.Op + " ?", Vars: []any{operand(p.Left), operand(p.Right)}}
}
