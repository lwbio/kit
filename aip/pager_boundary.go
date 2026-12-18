package aip

import (
	"encoding/binary"
	"fmt"
	"reflect"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/lwbio/kit/aip/filtering"
	"go.einride.tech/aip/ordering"
	expr "google.golang.org/genproto/googleapis/api/expr/v1alpha1"
)

func (c sortColumn) encode(row reflect.Value) ([]byte, error) {
	v, err := c.value(row)
	if err != nil {
		return nil, err
	}
	switch x := v.Interface().(type) {
	case time.Time:
		x = x.UTC()
		if x.Year() < 1 || x.Year() > 9999 {
			return nil, fmt.Errorf("invalid timestamp for %s", c.name)
		}
		return x.MarshalBinary()
	case uuid.UUID:
		return x[:], nil
	}
	switch v.Kind() {
	case reflect.String:
		if utf8.ValidString(v.String()) {
			return []byte(v.String()), nil
		}
	case reflect.Bool:
		if v.Bool() {
			return []byte{1}, nil
		}
		return []byte{0}, nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return binary.AppendVarint(nil, v.Int()), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return binary.AppendUvarint(nil, v.Uint()), nil
	}
	return nil, fmt.Errorf("invalid sort value for %s", c.name)
}

func (c sortColumn) decode(raw []byte) (*expr.Expr, error) {
	switch c.typ {
	case reflect.TypeFor[time.Time]():
		var stamp time.Time
		if err := stamp.UnmarshalBinary(raw); err == nil && stamp.Year() >= 1 && stamp.Year() <= 9999 {
			return filtering.TimeStamp(stamp), nil
		}
	case reflect.TypeFor[uuid.UUID]():
		if id, err := uuid.FromBytes(raw); err == nil {
			return filtering.String(id.String()), nil
		}
	default:
		switch c.typ.Kind() {
		case reflect.String:
			if utf8.Valid(raw) {
				return filtering.String(string(raw)), nil
			}
		case reflect.Bool:
			if len(raw) == 1 && raw[0] <= 1 {
				return filtering.Bool(raw[0] == 1), nil
			}
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			if n, k := binary.Varint(raw); k > 0 && k == len(raw) && !c.typ.OverflowInt(n) {
				return filtering.Int(n), nil
			}
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			if n, k := binary.Uvarint(raw); k > 0 && k == len(raw) && !c.typ.OverflowUint(n) {
				return filtering.Uint(n), nil
			}
		}
	}
	return nil, fmt.Errorf("invalid sort value for %s", c.name)
}

// Build a > x OR (a = x AND (b < y OR ...)), preserving each sort direction.
func seek(order []ordering.Field, columns []sortColumn, values [][]byte) (*expr.Expr, error) {
	var tail *expr.Expr
	for i := len(order) - 1; i >= 0; i-- {
		f := order[i]
		value, err := columns[i].decode(values[i])
		if err != nil {
			return nil, err
		}
		compare := filtering.Gt
		if f.Desc {
			compare = filtering.Lt
		}
		next := compare(f.Path, value)
		if tail != nil {
			next = filtering.Or(next, filtering.And(filtering.Eq(f.Path, value), tail))
		}
		tail = next
	}
	return tail, nil
}
