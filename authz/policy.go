// Package authz enforces access declarations against authenticated request identities.
package authz

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/lwbio/kit/auth"
	av1 "github.com/lwbio/kit/auth/api/v1"
	v1 "github.com/lwbio/kit/authz/api/v1"
	"github.com/lwbio/kit/authz/internal/declaration"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/reflect/protoregistry"
)

type DecisionRequest struct{ Subject, Object, Action string }
type Authorizer interface {
	Enforce(context.Context, DecisionRequest) (bool, error)
}

type BatchAuthorizer interface {
	BatchEnforce(context.Context, []DecisionRequest) ([]bool, error)
}

type AuthorizerFunc func(context.Context, DecisionRequest) (bool, error)

func (f AuthorizerFunc) Enforce(ctx context.Context, r DecisionRequest) (bool, error) {
	if f == nil {
		return false, errors.New("authz: nil authorizer")
	}
	return f(ctx, r)
}

// Policy borrows the enforcers. Their creator manages their lifetime.
type Policy struct {
	user, service Authorizer
	services      []string
	anonymous     map[string]bool
	ops           map[string]declaration.OperationPolicy
}
type Option func(*Policy)

// WithServices restricts application declarations and internal RPCs to linked
// protobuf service names. Built-in login, session and permission routes remain available.
func WithServices(names ...string) Option {
	return func(p *Policy) {
		if len(names) == 0 || p.services != nil {
			panic("authz: expected a single nonempty service list")
		}
		p.services = slices.Clone(names)
	}
}

func WithUserEnforcer(e Authorizer) Option {
	return func(p *Policy) {
		if e == nil || p.user != nil {
			panic("authz: nil or duplicate user enforcer")
		}
		p.user = e
	}
}

func WithServiceEnforcer(e Authorizer) Option {
	return func(p *Policy) {
		if e == nil || p.service != nil {
			panic("authz: nil or duplicate service enforcer")
		}
		p.service = e
	}
}

// WithAnonymousMethods explicitly exposes linked user entrypoints without authentication.
func WithAnonymousMethods(methods ...string) Option {
	return func(p *Policy) {
		if p.anonymous == nil {
			p.anonymous = map[string]bool{}
		}
		for _, op := range methods {
			p.anonymous[op] = true
		}
	}
}
func NewPolicy(opts ...Option) *Policy {
	p := new(Policy)
	for _, o := range opts {
		if o == nil {
			panic("authz: nil policy option")
		}
		o(p)
	}
	for _, e := range []Authorizer{p.user, p.service} {
		if v, ok := e.(interface{ Validate() error }); ok {
			if err := v.Validate(); err != nil {
				panic(err)
			}
		}
	}
	p.ops = p.compile()
	return p
}

func (p *Policy) compile() map[string]declaration.OperationPolicy {
	names := p.services
	if len(names) > 0 {
		names = append(slices.Clip(names), "kit.authz.v1.AuthzService")
	}
	ops, err := declaration.Compile(protoregistry.GlobalFiles, names...)
	if err != nil {
		panic(err)
	}
	for op := range p.anonymous {
		if m, ok := ops[op]; !ok || m.RequireUser {
			panic("authz: invalid anonymous method " + op)
		}
	}
	return ops
}

// PermissionCodes returns the user permissions declared in this policy's scope.
func (p *Policy) PermissionCodes() []string {
	var codes []string
	for _, op := range p.ops {
		if len(op.Permissions) > 0 {
			codes = append(codes, op.Permissions...)
		}
	}
	slices.Sort(codes)
	return slices.Compact(codes)
}

func (p *Policy) UserEnforcer() Authorizer { return p.user }
func unauthorized() error                  { return av1.ErrorUnauthenticated("valid credentials required") }
func forbidden() error                     { return v1.ErrorPermissionDenied("access denied") }
func unavailable() error                   { return v1.ErrorPolicyUnavailable("authorization unavailable") }
func decide(ctx context.Context, e Authorizer, r DecisionRequest) (bool, error) {
	if e == nil {
		return false, unavailable()
	}
	ok, err := e.Enforce(ctx, r)
	if err != nil {
		return false, unavailable()
	}
	return ok, nil
}

func (p *Policy) Can(ctx context.Context, code string) (bool, error) {
	u, ok := auth.UserFromContext(ctx)
	if !ok {
		return false, unauthorized()
	}
	if !declaration.Valid(code) {
		return false, forbidden()
	}
	return decide(ctx, p.user, userRequest(u.UserID, code))
}

// userRequest expects a validated permission code.
func userRequest(id, code string) DecisionRequest {
	i := strings.LastIndexByte(code, '.')
	return DecisionRequest{Subject: "user:" + id, Object: code[:i], Action: code[i+1:]}
}

func (p *Policy) Require(ctx context.Context, code string) error {
	ok, err := p.Can(ctx, code)
	if err != nil {
		return err
	}
	if !ok {
		return forbidden()
	}
	return nil
}

// CheckManyForUser evaluates user permissions in input order for an explicit user.
// Prefer Can or Require when authorizing the current request.
func (p *Policy) CheckManyForUser(ctx context.Context, id string, codes []string) ([]bool, error) {
	if id == "" {
		return nil, unauthorized()
	}
	if len(codes) == 0 {
		return []bool{}, nil
	}
	requests := make([]DecisionRequest, len(codes))
	for i, code := range codes {
		if !declaration.Valid(code) {
			return nil, forbidden()
		}
		requests[i] = userRequest(id, code)
	}
	if batch, ok := p.user.(BatchAuthorizer); ok {
		allowed, err := batch.BatchEnforce(ctx, requests)
		if err != nil || len(allowed) != len(codes) {
			return nil, unavailable()
		}
		return allowed, nil
	}
	if p.user == nil {
		return nil, unavailable()
	}
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(8)
	out := make([]bool, len(requests))
	for i, r := range requests {
		group.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			ok, err := p.user.Enforce(ctx, r)
			out[i] = ok
			return err
		})
	}
	if group.Wait() != nil {
		return nil, unavailable()
	}
	return out, nil
}
