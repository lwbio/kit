// Package filtering compiles checked AIP filters for SQL and in-memory matching.
package filtering

import (
	"fmt"
	"time"

	aip "go.einride.tech/aip/filtering"
	expr "google.golang.org/genproto/googleapis/api/expr/v1alpha1"
)

// Operand is a domain field reference or a typed literal.
type Operand struct {
	Field string
	Value any
}

// Predicate is a storage-independent filter shared by queries and event matching.
// Operators are and, or, not, =, !=, <, <=, >, >=, contains, and true.
type Predicate struct {
	Op          string
	Children    []*Predicate
	Left, Right Operand
}

func Compile(f *expr.Expr, fields map[string]string) (*Predicate, error) {
	if f == nil {
		return &Predicate{Op: "true"}, nil
	}
	return compilePredicate(f, fields)
}
func compilePredicate(e *expr.Expr, fields map[string]string) (*Predicate, error) {
	if e == nil {
		return nil, fmt.Errorf("unsupported filter expression")
	}
	if ident := e.GetIdentExpr(); ident != nil {
		if fields[ident.Name] != "bool" {
			return nil, fmt.Errorf("unsupported filter expression")
		}
		return &Predicate{Op: "=", Left: Operand{Field: ident.Name}, Right: Operand{Value: true}}, nil
	}
	if c := e.GetConstExpr(); c != nil {
		if _, ok := c.ConstantKind.(*expr.Constant_BoolValue); !ok {
			return nil, fmt.Errorf("unsupported filter expression")
		}
		return &Predicate{Op: "=", Left: Operand{Value: c.GetBoolValue()}, Right: Operand{Value: true}}, nil
	}
	call := e.GetCallExpr()
	if call == nil {
		return nil, fmt.Errorf("unsupported filter expression")
	}
	ops := map[string]string{
		aip.FunctionAnd: "and", aip.FunctionFuzzyAnd: "and", aip.FunctionOr: "or", aip.FunctionNot: "not",
		aip.FunctionEquals: "=", aip.FunctionNotEquals: "!=", aip.FunctionLessThan: "<", aip.FunctionLessEquals: "<=",
		aip.FunctionGreaterThan: ">", aip.FunctionGreaterEquals: ">=", aip.FunctionHas: "contains",
	}
	op, ok := ops[call.Function]
	if !ok {
		return nil, fmt.Errorf("unsupported filter expression")
	}
	p := &Predicate{Op: op}
	if op == "and" || op == "or" || op == "not" {
		if len(call.Args) == 0 || (op == "not" && len(call.Args) != 1) {
			return nil, fmt.Errorf("unsupported filter expression")
		}
		for _, arg := range call.Args {
			child, err := compilePredicate(arg, fields)
			if err != nil {
				return nil, err
			}
			p.Children = append(p.Children, child)
		}
		return p, nil
	}
	if len(call.Args) != 2 {
		return nil, fmt.Errorf("unsupported filter expression")
	}
	var leftType, rightType string
	var err error
	p.Left, leftType, err = compileOperand(call.Args[0], fields)
	if err != nil {
		return nil, err
	}
	p.Right, rightType, err = compileOperand(call.Args[1], fields)
	if err != nil {
		return nil, err
	}
	// AIP accepts quoted RFC3339 literals against timestamp fields without
	// rewriting the checked expression into a timestamp() call.
	if leftType == "time" && rightType == "string" && p.Right.Field == "" {
		stamp, err := time.Parse(time.RFC3339Nano, p.Right.Value.(string))
		if err != nil {
			return nil, fmt.Errorf("unsupported filter expression")
		}
		p.Right.Value, rightType = stamp, "time"
	}
	if rightType == "time" && leftType == "string" && p.Left.Field == "" {
		stamp, err := time.Parse(time.RFC3339Nano, p.Left.Value.(string))
		if err != nil {
			return nil, fmt.Errorf("unsupported filter expression")
		}
		p.Left.Value, leftType = stamp, "time"
	}
	if leftType == "uint" && rightType == "int" && p.Right.Field == "" && p.Right.Value.(int64) >= 0 {
		p.Right.Value, rightType = uint64(p.Right.Value.(int64)), "uint"
	}
	if leftType != rightType || (op == "contains" && (leftType != "string" || p.Left.Field == "" || p.Right.Field != "")) {
		return nil, fmt.Errorf("unsupported filter expression")
	}
	return p, nil
}
func compileOperand(e *expr.Expr, fields map[string]string) (Operand, string, error) {
	if ident := e.GetIdentExpr(); ident != nil {
		field := ident.Name
		if typ, ok := fields[field]; ok {
			return Operand{Field: field}, typ, nil
		}
	}
	if c := e.GetConstExpr(); c != nil {
		switch c.ConstantKind.(type) {
		case *expr.Constant_Uint64Value:
			return Operand{Value: c.GetUint64Value()}, "uint", nil
		case *expr.Constant_DoubleValue:
			return Operand{Value: c.GetDoubleValue()}, "float", nil
		case *expr.Constant_Int64Value:
			return Operand{Value: c.GetInt64Value()}, "int", nil
		case *expr.Constant_StringValue:
			return Operand{Value: c.GetStringValue()}, "string", nil
		case *expr.Constant_BoolValue:
			return Operand{Value: c.GetBoolValue()}, "bool", nil
		case *expr.Constant_TimestampValue:
			return Operand{Value: c.GetTimestampValue().AsTime()}, "time", nil
		}
	}
	if call := e.GetCallExpr(); call != nil && call.Function == aip.FunctionTimestamp && len(call.Args) == 1 {
		c := call.Args[0].GetConstExpr()
		if c != nil {
			value, err := time.Parse(time.RFC3339Nano, c.GetStringValue())
			if err == nil {
				return Operand{Value: value}, "time", nil
			}
		}
	}
	return Operand{}, "", fmt.Errorf("unsupported filter expression")
}
