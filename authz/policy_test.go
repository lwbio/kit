package authz

import (
	"context"
	"testing"

	v1 "github.com/lwbio/kit/authz/api/v1"
	"github.com/lwbio/kit/authz/authzpb"
	"github.com/lwbio/kit/authz/internal/declaration"
)

type fixedBatch []bool

func (f fixedBatch) Enforce(context.Context, DecisionRequest) (bool, error) {
	panic("unexpected single decision")
}
func (f fixedBatch) BatchEnforce(_ context.Context, rs []DecisionRequest) ([]bool, error) {
	if len(rs) != 2 || rs[0].Subject != "user:alice" || rs[1].Object != "org.order" {
		panic("invalid batch")
	}
	return f, nil
}
func TestPermissionMatch(t *testing.T) {
	p := NewPolicy(WithUserEnforcer(fixedBatch{true, false}))
	r := declaration.OperationPolicy{Permissions: []string{"order.read", "org.order.read"}}
	if err := p.checkPermissions(t.Context(), "alice", r); !v1.IsPermissionDenied(err) {
		t.Fatal(err)
	}
	r.Match = authzpb.Match_ANY
	if err := p.checkPermissions(t.Context(), "alice", r); err != nil {
		t.Fatal(err)
	}
	p = NewPolicy(WithUserEnforcer(fixedBatch{true}))
	if err := p.checkPermissions(t.Context(), "alice", r); !v1.IsPolicyUnavailable(err) {
		t.Fatal(err)
	}
}
