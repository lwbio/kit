// Package gormquery maps filter expressions, ordering and explicit updates to GORM.
package gormquery

import (
	"fmt"
	"reflect"
	"sync"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/schema"
)

type model struct {
	types    map[string]string
	columns  map[string]any
	writable map[string]*schema.Field
}

var models sync.Map

func modelFor[T any](db *gorm.DB) (*model, error) {
	if reflect.TypeFor[T]().Kind() != reflect.Struct {
		return nil, fmt.Errorf("expected a GORM struct model")
	}
	var row T
	stmt := &gorm.Statement{DB: db}
	if err := stmt.Parse(&row); err != nil {
		return nil, err
	}
	s := stmt.Schema
	if cached, ok := models.Load(s); ok {
		return cached.(*model), nil
	}
	m := &model{types: map[string]string{}, columns: map[string]any{}, writable: map[string]*schema.Field{}}
	for name, f := range s.FieldsByDBName {
		if !f.PrimaryKey && f.Updatable {
			m.writable[name] = f
		}
		if typ := columnType(f.FieldType); typ != "" && f.Readable {
			m.types[name] = typ
			m.columns[name] = clause.Column{Name: name}
		}
	}
	if policy, ok := any(row).(Policy); ok {
		for _, name := range policy.ReadOnlyFields() {
			if s.FieldsByDBName[name] == nil {
				return nil, fmt.Errorf("unknown read-only field %q", name)
			}
			delete(m.writable, name)
		}
	}
	actual, _ := models.LoadOrStore(s, m)
	return actual.(*model), nil
}

func columnType(t reflect.Type) string {
	switch t {
	case reflect.TypeFor[time.Time]():
		return "time"
	case reflect.TypeFor[uuid.UUID]():
		return "string"
	}
	switch t.Kind() {
	case reflect.String:
		return "string"
	case reflect.Bool:
		return "bool"
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return "int"
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return "uint"
	case reflect.Float32, reflect.Float64:
		return "float"
	}
	return ""
}

// Validate checks the model and warms the schema cache.
func Validate[T any](db *gorm.DB) error { _, err := modelFor[T](db); return err }
