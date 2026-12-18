package gormquery

import (
	"reflect"

	"github.com/go-kratos/kratos/v3/errors"
	"gorm.io/gorm"
)

// Policy declares extra columns excluded from explicit updates.
// Primary keys are always excluded.
type Policy interface{ ReadOnlyFields() []string }

// Updates retains selected zero values and excludes primary keys and read-only columns.
func Updates[T Policy](db *gorm.DB, row *T, fields []string) (map[string]any, error) {
	m, err := modelFor[T](db)
	if err != nil {
		return nil, err
	}
	values := make(map[string]any, len(fields))
	for _, name := range fields {
		f := m.writable[name]
		if f == nil {
			return nil, errors.BadRequest("INVALID_LIST_ARGUMENT", "unsupported update field "+name)
		}
		value, _ := f.ValueOf(db.Statement.Context, reflect.ValueOf(row))
		values[name] = value
	}
	return values, nil
}
