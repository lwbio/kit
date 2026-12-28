package web_test

import (
	"context"
	"testing"
	"time"

	"github.com/lwbio/kit/authz"
	"github.com/lwbio/kit/authz/web"
)

type engine struct {
	version time.Time
	calls   int
	ready   bool
}

func (e *engine) Revision() time.Time { return e.version }
func (e *engine) Ready() bool         { return e.ready }
func (e *engine) Enforce(context.Context, authz.DecisionRequest) (bool, error) {
	panic("expected a batch decision")
}

func (e *engine) BatchEnforce(_ context.Context, reqs []authz.DecisionRequest) ([]bool, error) {
	e.calls++
	allow := make([]bool, len(reqs))
	for i, r := range reqs {
		allow[i] = e.calls == 1 && r.Subject == "user:alice" && r.Action == "read"
	}
	return allow, nil
}

func TestPermissionCache(t *testing.T) {
	e := &engine{version: time.Now(), ready: true}
	p := web.NewPermissions(authz.NewPolicy(authz.WithUserEnforcer(e)), web.WithExtraPermissions("doc.read", "doc.edit", "doc.read"))
	for range 2 {
		codes, err := p.GrantedPermissions(t.Context(), "alice")
		if err != nil || len(codes) != 1 || codes[0] != "doc.read" {
			t.Fatal(codes, err)
		}
		codes[0] = "mutated"
	}
	e.version = e.version.Add(time.Second)
	if codes, err := p.GrantedPermissions(t.Context(), "alice"); err != nil || len(codes) != 0 || e.calls != 2 {
		t.Fatal(codes, err, e.calls)
	}
	e.ready = false
	if _, err := p.GrantedPermissions(t.Context(), "alice"); err == nil {
		t.Fatal("stale cache served")
	}
}
