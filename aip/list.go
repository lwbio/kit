// Package aip parses protobuf-declared list and update mask policies independently of transport.
package aip

import (
	"fmt"

	"github.com/go-kratos/kratos/v3/errors"
	"github.com/lwbio/kit/aip/aippb"
	"go.einride.tech/aip/filtering"
	"go.einride.tech/aip/ordering"
	expr "google.golang.org/genproto/googleapis/api/expr/v1alpha1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func listRequest(req proto.Message) (protoreflect.Message, *compiledRules, error) {
	if req == nil || !req.ProtoReflect().IsValid() {
		return nil, nil, invalid("request", "must be a non-nil protobuf message")
	}
	ref := req.ProtoReflect()
	rules, err := rulesFor(ref.Descriptor())
	if err == nil {
		err = rules.listErr
	}
	if err != nil {
		return nil, nil, invalidRules(err)
	}
	return ref, rules, nil
}

func invalid(field, message string) error {
	return errors.BadRequest("INVALID_LIST_ARGUMENT", field+": "+message)
}

func missingRule(ref protoreflect.Message, field string) error {
	return errors.InternalServer("INVALID_LIST_RULES", fmt.Sprintf("%s: missing %s policy", ref.Descriptor().FullName(), field))
}

type filterRule struct {
	field        protoreflect.FieldDescriptor
	declarations *filtering.Declarations
}

type orderRule struct {
	field protoreflect.FieldDescriptor
	paths []string
}

// ParseFilter parses an annotated filter independently of pagination.
func ParseFilter(req proto.Message) (*expr.Expr, error) {
	ref, rules, err := listRequest(req)
	if err != nil {
		return nil, err
	}
	return rules.filter.parse(ref)
}

func (r *filterRule) parse(ref protoreflect.Message) (*expr.Expr, error) {
	if r == nil {
		return nil, missingRule(ref, "filter")
	}
	filter, err := filtering.ParseFilterString(ref.Get(r.field).String(), r.declarations)
	if err != nil {
		return nil, invalid("filter", err.Error())
	}
	return filter.CheckedExpr.GetExpr(), nil
}

// ParseOrderBy parses and checks the annotated sort paths independently of pagination.
func ParseOrderBy(req proto.Message) (ordering.OrderBy, error) {
	ref, rules, err := listRequest(req)
	if err != nil {
		return ordering.OrderBy{}, err
	}
	return rules.order.parse(ref)
}

func (r *orderRule) parse(ref protoreflect.Message) (ordering.OrderBy, error) {
	if r == nil {
		return ordering.OrderBy{}, missingRule(ref, "order_by")
	}
	var order ordering.OrderBy
	if err := order.UnmarshalString(ref.Get(r.field).String()); err != nil {
		return ordering.OrderBy{}, invalid("order_by", err.Error())
	}
	if err := order.ValidateForPaths(r.paths...); err != nil {
		return ordering.OrderBy{}, invalid("order_by", err.Error())
	}
	return order, nil
}

func (r *compiledRules) compileList(md protoreflect.MessageDescriptor) error {
	var resource protoreflect.FullName
	if fd := activeField(md, "filter"); fd != nil {
		fields, err := listFields(fd, aippb.E_Filtering)
		if err != nil {
			return err
		}
		resource = fields.resource
		opts := []filtering.DeclarationOption{filtering.DeclareStandardFunctions()}
		for _, field := range fields.fields {
			opts = append(opts, filtering.DeclareIdent(field.path, listFieldType(field.leaf)))
		}
		declarations, err := filtering.NewDeclarations(opts...)
		if err != nil {
			return fmt.Errorf("%s: %w", fd.FullName(), err)
		}
		r.filter = &filterRule{field: fd, declarations: declarations}
	}
	if fd := activeField(md, "order_by"); fd != nil {
		fields, err := listFields(fd, aippb.E_Ordering)
		if err != nil {
			return err
		}
		if resource != "" && resource != fields.resource {
			return fmt.Errorf("%s: filter and order_by must use the same resource", md.FullName())
		}
		order := &orderRule{field: fd}
		for _, field := range fields.fields {
			order.paths = append(order.paths, field.path)
		}
		r.order = order
	}
	page, err := compilePage(md)
	r.page = page
	return err
}

func listFields(fd protoreflect.FieldDescriptor, ext protoreflect.ExtensionType) (*fieldsRule, error) {
	if fd.IsList() || fd.Kind() != protoreflect.StringKind {
		return nil, fmt.Errorf("%s: expected a singular string", fd.FullName())
	}
	rule, err := parseFieldsRule(fd, ext)
	if err != nil {
		return nil, err
	}
	for _, field := range rule.fields {
		if listFieldType(field.leaf) == nil {
			return nil, fmt.Errorf("%s: unsupported field path or type %q", fd.FullName(), field.path)
		}
	}
	return rule, nil
}

func listFieldType(fd protoreflect.FieldDescriptor) *expr.Type {
	if fd.IsList() || fd.IsMap() {
		return nil
	}
	switch fd.Kind() {
	case protoreflect.StringKind:
		return filtering.TypeString
	case protoreflect.BoolKind:
		return filtering.TypeBool
	case protoreflect.Int32Kind, protoreflect.Int64Kind, protoreflect.Sint32Kind, protoreflect.Sint64Kind, protoreflect.Sfixed32Kind, protoreflect.Sfixed64Kind:
		return filtering.TypeInt
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		return filtering.TypeFloat
	case protoreflect.MessageKind:
		switch fd.Message().FullName() {
		case "google.protobuf.Timestamp":
			return filtering.TypeTimestamp
		case "google.protobuf.Duration":
			return filtering.TypeDuration
		}
	}
	return nil
}
