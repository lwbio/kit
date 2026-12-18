package filtering

import (
	"time"

	"go.einride.tech/aip/filtering"
	"golang.org/x/exp/constraints"
	expr "google.golang.org/genproto/googleapis/api/expr/v1alpha1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Commonly used value constructors.

func Int[T constraints.Integer](value T) *expr.Expr {
	return filtering.Int(int64(value))
}

func Uint[T constraints.Unsigned](value T) *expr.Expr {
	return &expr.Expr{ExprKind: &expr.Expr_ConstExpr{ConstExpr: &expr.Constant{ConstantKind: &expr.Constant_Uint64Value{Uint64Value: uint64(value)}}}}
}

func Float[T constraints.Float](value T) *expr.Expr {
	return filtering.Float(float64(value))
}

func String[T ~string](value T) *expr.Expr {
	return filtering.String(string(value))
}

func Bool[T ~bool](value T) *expr.Expr {
	return &expr.Expr{
		ExprKind: &expr.Expr_ConstExpr{
			ConstExpr: &expr.Constant{
				ConstantKind: &expr.Constant_BoolValue{
					BoolValue: bool(value),
				},
			},
		},
	}
}

func TimeStamp(value time.Time) *expr.Expr {
	return &expr.Expr{ExprKind: &expr.Expr_ConstExpr{ConstExpr: &expr.Constant{ConstantKind: &expr.Constant_TimestampValue{TimestampValue: timestamppb.New(value)}}}}
}

func Duration(value time.Duration) *expr.Expr {
	return filtering.Duration(value)
}

func Enum(e protoreflect.Enum) *expr.Expr {
	return &expr.Expr{
		ExprKind: &expr.Expr_ConstExpr{
			ConstExpr: &expr.Constant{
				ConstantKind: &expr.Constant_Int64Value{
					Int64Value: int64(e.Number()),
				},
			},
		},
	}
}

// Commonly used functions for building expressions.

func Eq(field string, value *expr.Expr) *expr.Expr {
	return filtering.Equals(filtering.Text(field), value)
}

// An absent client filter contributes no condition, even for an OR group.
func combine(join func(...*expr.Expr) *expr.Expr, args []*expr.Expr) *expr.Expr {
	parts := make([]*expr.Expr, 0, len(args))
	for _, arg := range args {
		if arg != nil {
			parts = append(parts, arg)
		}
	}
	switch len(parts) {
	case 0:
		return nil
	case 1:
		return parts[0]
	}
	return join(parts...)
}

func And(args ...*expr.Expr) *expr.Expr {
	return combine(filtering.And, args)
}

func Or(args ...*expr.Expr) *expr.Expr {
	return combine(filtering.Or, args)
}

func Not(arg *expr.Expr) *expr.Expr {
	return filtering.Not(arg)
}

func Ne(field string, value *expr.Expr) *expr.Expr {
	return filtering.NotEquals(filtering.Text(field), value)
}

func Lt(field string, value *expr.Expr) *expr.Expr {
	return filtering.LessThan(filtering.Text(field), value)
}

func Lte(field string, value *expr.Expr) *expr.Expr {
	return filtering.LessEquals(filtering.Text(field), value)
}

func Gt(field string, value *expr.Expr) *expr.Expr {
	return filtering.GreaterThan(filtering.Text(field), value)
}

func Gte(field string, value *expr.Expr) *expr.Expr {
	return filtering.GreaterEquals(filtering.Text(field), value)
}

func Has(field string, value *expr.Expr) *expr.Expr {
	return filtering.Has(filtering.Text(field), value)
}

func IsNull(field string) *expr.Expr {
	return filtering.Equals(filtering.Text(field), nil)
}

func IsNotNull(field string) *expr.Expr {
	return filtering.NotEquals(filtering.Text(field), nil)
}

func IsZeroTime(field string) *expr.Expr {
	return filtering.Equals(filtering.Text(field), filtering.Timestamp(time.Time{}))
}

func IsNotZeroTime(field string) *expr.Expr {
	return filtering.NotEquals(filtering.Text(field), filtering.Timestamp(time.Time{}))
}

// RenameFields copies an expression and translates only field identifiers.
func RenameFields(f *expr.Expr, names map[string]string) *expr.Expr {
	out := proto.CloneOf(f)
	var walk func(*expr.Expr)
	walk = func(node *expr.Expr) {
		if ident := node.GetIdentExpr(); ident != nil {
			if name, ok := names[ident.Name]; ok {
				ident.Name = name
			}
		}
		for _, arg := range node.GetCallExpr().GetArgs() {
			walk(arg)
		}
	}
	walk(out)
	return out
}
