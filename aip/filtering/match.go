package filtering

import (
	"cmp"
	"reflect"
	"strings"
	"time"

	"github.com/google/uuid"
)

func (o Operand) value(value func(string) any) any {
	if o.Field != "" {
		return normalize(value(o.Field))
	}
	return o.Value
}

// Match the literal types used by the expression compiler and pager. A domain
// field can have a narrower width or a named Go type (for example, type ID int).
func normalize(v any) any {
	switch x := v.(type) {
	case time.Time, bool, string, int64, uint64, float64:
		return x
	case uuid.UUID:
		return x.String()
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return rv.Int()
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return rv.Uint()
	case reflect.Float32, reflect.Float64:
		return rv.Float()
	case reflect.Bool:
		return rv.Bool()
	case reflect.String:
		return rv.String()
	}
	return nil
}

// Matches evaluates a filter against values supplied by the caller.
func (p *Predicate) Matches(value func(string) any) bool {
	if value == nil {
		return false
	}
	switch p.Op {
	case "true":
		return true
	case "and":
		for _, c := range p.Children {
			if !c.Matches(value) {
				return false
			}
		}
		return true
	case "or":
		for _, c := range p.Children {
			if c.Matches(value) {
				return true
			}
		}
		return false
	case "not":
		return !p.Children[0].Matches(value)
	}
	left, right := p.Left.value(value), p.Right.value(value)
	if left == nil || reflect.TypeOf(left) != reflect.TypeOf(right) {
		return false
	}
	var order int
	switch l := left.(type) {
	case uint64:
		order = cmp.Compare(l, right.(uint64))
	case float64:
		order = cmp.Compare(l, right.(float64))
	case int64:
		order = cmp.Compare(l, right.(int64))
	case string:
		if p.Op == "contains" {
			return strings.Contains(l, right.(string))
		}
		order = cmp.Compare(l, right.(string))
	case bool:
		r := right.(bool)
		if l != r {
			if l {
				order = 1
			} else {
				order = -1
			}
		}
	case time.Time:
		order = l.Compare(right.(time.Time))
	default:
		return false
	}
	switch p.Op {
	case "=":
		return order == 0
	case "!=":
		return order != 0
	case "<":
		return order < 0
	case "<=":
		return order <= 0
	case ">":
		return order > 0
	case ">=":
		return order >= 0
	}
	return false
}
