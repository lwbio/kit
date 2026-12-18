package aip

import (
	"fmt"
	"reflect"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/google/uuid"
	"github.com/lwbio/kit/internal/fieldoptions"
	api "google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type sortColumn struct {
	name       string
	typ        reflect.Type
	index      int
	protoField protoreflect.FieldDescriptor
}

type pagerMetadata struct {
	fields map[string]sortColumn
	unique []string
}

var pagerTypes sync.Map

// CheckPager verifies domain tags or protobuf identifiers before serving requests.
func CheckPager[T any]() error {
	_, err := metadataFor(reflect.TypeFor[T]())
	return err
}

func metadataFor(t reflect.Type) (*pagerMetadata, error) {
	cached, ok := pagerTypes.Load(t)
	if !ok {
		cached, _ = pagerTypes.LoadOrStore(t, sync.OnceValues(func() (*pagerMetadata, error) { return buildMetadata(t) }))
	}
	return cached.(func() (*pagerMetadata, error))()
}

func buildMetadata(t reflect.Type) (*pagerMetadata, error) {
	m := &pagerMetadata{fields: make(map[string]sortColumn)}
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return nil, fmt.Errorf("%s: expected a struct or pointer to struct", t)
	}
	if msg, ok := reflect.New(t).Interface().(proto.Message); ok {
		md := msg.ProtoReflect().Descriptor()
		if md == nil {
			return nil, fmt.Errorf("%s: missing protobuf descriptor", t)
		}
		for i := 0; i < md.Fields().Len(); i++ {
			fd := md.Fields().Get(i)
			unique := fieldoptions.HasBehavior(fd, api.FieldBehavior_IDENTIFIER)
			col := sortColumn{name: string(fd.Name()), protoField: fd}
			if !fd.IsList() && !fd.IsMap() {
				if fd.Message() == nil {
					col.typ = reflect.TypeOf(fd.Default().Interface())
				} else if fd.Message().FullName() == "google.protobuf.Timestamp" {
					col.typ = reflect.TypeFor[time.Time]()
				}
			}
			if err := m.add(col, unique); err != nil {
				return nil, err
			}
		}
	} else {
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			tag, explicit := f.Tag.Lookup("aip")
			if tag == "-" || !f.IsExported() && !explicit {
				continue
			}
			if !f.IsExported() {
				return nil, fmt.Errorf("%s: tagged field must be exported", f.Name)
			}
			name, opt, comma := strings.Cut(tag, ",")
			if comma && opt != "unique" {
				return nil, fmt.Errorf("%s: invalid aip tag %q", f.Name, tag)
			}
			unique := tag == "unique" || opt == "unique"
			if name == "" || tag == "unique" {
				name = snakeCase(f.Name)
			}
			for _, part := range strings.Split(name, ".") {
				if !protoreflect.Name(part).IsValid() {
					return nil, fmt.Errorf("%s: invalid field path %q", f.Name, name)
				}
			}
			col := sortColumn{name: name, index: i, typ: f.Type}
			if explicit && !col.supported() {
				return nil, fmt.Errorf("unsupported sort field %q (%s)", name, f.Type)
			}
			if err := m.add(col, unique); err != nil {
				return nil, err
			}
		}
	}
	if len(m.unique) == 0 {
		return nil, fmt.Errorf("%s: missing aip unique key or protobuf IDENTIFIER", t)
	}
	return m, nil
}

func (m *pagerMetadata) add(c sortColumn, unique bool) error {
	if _, ok := m.fields[c.name]; ok {
		return fmt.Errorf("duplicate pager field %q", c.name)
	}
	if unique {
		if !c.supported() {
			return fmt.Errorf("unsupported unique field %q", c.name)
		}
		m.unique = append(m.unique, c.name)
	}
	m.fields[c.name] = c
	return nil
}

func (c sortColumn) supported() bool {
	if c.typ == nil {
		return false
	}
	if c.typ == reflect.TypeFor[time.Time]() || c.typ == reflect.TypeFor[uuid.UUID]() {
		return true
	}
	switch c.typ.Kind() {
	case reflect.String, reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64, reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return true
	}
	return false
}

func (c sortColumn) value(row reflect.Value) (reflect.Value, error) {
	if row.Kind() == reflect.Pointer {
		if row.IsNil() {
			return reflect.Value{}, fmt.Errorf("nil boundary row")
		}
		row = row.Elem()
	}
	if c.protoField == nil {
		return row.Field(c.index), nil
	}
	if !row.CanAddr() {
		return reflect.Value{}, fmt.Errorf("protobuf row must be addressable")
	}
	msg := row.Addr().Interface().(proto.Message).ProtoReflect()
	fd := c.protoField
	if fd.HasPresence() && !msg.Has(fd) {
		return reflect.Value{}, fmt.Errorf("missing sort value %s", fd.FullName())
	}
	v := msg.Get(fd)
	if fd.Message() != nil {
		stamp := v.Message().Interface().(*timestamppb.Timestamp)
		if err := stamp.CheckValid(); err != nil {
			return reflect.Value{}, err
		}
		return reflect.ValueOf(stamp.AsTime()), nil
	}
	return reflect.ValueOf(v.Interface()), nil
}

func snakeCase(s string) string {
	var out strings.Builder
	chars := []rune(s)
	for i, c := range chars {
		if i > 0 && unicode.IsUpper(c) {
			prev := chars[i-1]
			acronymEnd := unicode.IsUpper(prev) && i+1 < len(chars) && unicode.IsLower(chars[i+1])
			if acronymEnd || unicode.IsLower(prev) || unicode.IsDigit(prev) {
				out.WriteByte('_')
			}
		}
		out.WriteRune(unicode.ToLower(c))
	}
	return out.String()
}
