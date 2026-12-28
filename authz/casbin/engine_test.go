package casbin

import (
	"context"
	"testing"

	"github.com/lwbio/kit/authz"
)

func TestUserRules(t *testing.T) {
	ctx := t.Context()
	e, err := NewUser(ctx, func(context.Context) (PolicySnapshot, error) {
		return PolicySnapshot{
			Groups: [][2]string{{"user:a", "role:test"}},
			Rules: []Rule{
				{Subject: "role:test", Object: "order", Action: "read"},
				{Subject: "role:test", Object: "order", Action: "write"},
				{Subject: "user:a", Object: "order", Action: "write", Deny: true},
			},
		}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	got, err := e.BatchEnforce(ctx, []authz.DecisionRequest{{Subject: "user:a", Object: "order", Action: "read"}, {Subject: "user:a", Object: "order", Action: "write"}})
	if err != nil || len(got) != 2 || !got[0] || got[1] {
		t.Fatal(got, err)
	}
}

func TestServiceMethods(t *testing.T) {
	const caller = "service:orders"
	const exact = "/shop.Stock/Reserve"
	ctx := t.Context()
	engine, err := NewService(ctx, func(context.Context) (PolicySnapshot, error) {
		return PolicySnapshot{
			Rules:        []Rule{{Subject: caller, Object: "shop.Stock", Action: "invoke"}},
			ExactMethods: []string{exact},
		}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	for _, tc := range []struct {
		object, action string
		allow          bool
	}{
		{"/shop.Stock/Read", "invoke", true},
		{exact, "invoke", false},
		{"/shop.Stock/Read", "read", false},
		{"shop.Stock", "read", false},
	} {
		allowed, err := engine.Enforce(ctx, authz.DecisionRequest{Subject: caller, Object: tc.object, Action: tc.action})
		if err != nil || allowed != tc.allow {
			t.Fatal(tc, allowed, err)
		}
	}
}
