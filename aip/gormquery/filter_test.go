package gormquery

import (
	"slices"
	"strings"
	"testing"

	"github.com/lwbio/kit/aip/filtering"
	"go.einride.tech/aip/ordering"
)

func TestQueryScopes(t *testing.T) {
	db := dryDB(t)
	value := "title' OR 1=1"
	f := filtering.And(
		filtering.Or(filtering.Eq("title", filtering.String(value)), filtering.Gt("id", filtering.Int(10))),
		filtering.Eq("project_id", filtering.Int(7)),
	)
	order := ordering.OrderBy{Fields: []ordering.Field{{Path: "title", Desc: true}, {Path: "id"}}}
	result := db.Scopes(Filter[row](f), OrderBy[row](order)).Limit(3).Find(&[]row{})
	if result.Error != nil {
		t.Fatal(result.Error)
	}
	stmt := result.Statement
	query := stmt.SQL.String()
	if strings.Contains(query, value) || !strings.Contains(query, "(`title` = ? OR `id` > ?) AND `project_id` = ?") || !strings.Contains(query, "ORDER BY `title` DESC,`id` LIMIT ?") || !slices.Equal(stmt.Vars, []any{value, int64(10), int64(7), 3}) {
		t.Fatalf("%s %v", query, stmt.Vars)
	}
	result = db.Scopes(Filter[row](nil), OrderBy[row](ordering.OrderBy{})).Find(&[]row{})
	if result.Error != nil || strings.Contains(result.Statement.SQL.String(), "ORDER BY") {
		t.Fatalf("unexpected default order: %v %s", result.Error, result.Statement.SQL.String())
	}
}

func TestUnsupportedFilterField(t *testing.T) {
	f := filtering.Eq("missing", filtering.String("ignored"))
	if err := dryDB(t).Scopes(Filter[row](f)).Find(&[]row{}).Error; err == nil {
		t.Fatal("unknown field accepted")
	}
}

func TestNegatedManualGroup(t *testing.T) {
	f := filtering.Not(filtering.And(
		filtering.Eq("completed", filtering.Bool(true)),
		filtering.Or(filtering.Eq("project_id", filtering.Int(1)), filtering.Eq("project_id", filtering.Int(3))),
	))
	stmt := dryDB(t).Scopes(Filter[row](f)).Find(&[]row{}).Statement
	if !strings.Contains(stmt.SQL.String(), "`completed` = ? AND (`project_id` = ? OR `project_id` = ?)") {
		t.Fatalf("lost AND under NOT: %s", stmt.SQL.String())
	}
}
