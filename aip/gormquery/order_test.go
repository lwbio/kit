package gormquery

import (
	"testing"

	"go.einride.tech/aip/ordering"
)

func TestUnsupportedOrderField(t *testing.T) {
	order := ordering.OrderBy{Fields: []ordering.Field{{Path: "id DESC"}}}
	if err := dryDB(t).Scopes(OrderBy[row](order)).Find(&[]row{}).Error; err == nil {
		t.Fatal("invalid order field accepted")
	}
}

func TestConflictingOrder(t *testing.T) {
	order := ordering.OrderBy{Fields: []ordering.Field{{Path: "id"}}}
	if err := dryDB(t).Order("title").Scopes(OrderBy[row](order)).Find(&[]row{}).Error; err == nil {
		t.Fatal("conflicting order accepted")
	}
}
