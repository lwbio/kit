package authz

import (
	"context"
	"slices"
	"strings"

	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/transport"
	"github.com/lwbio/kit/auth"
	av1 "github.com/lwbio/kit/auth/api/v1"
	v1 "github.com/lwbio/kit/authz/api/v1"
	"github.com/lwbio/kit/authz/authzpb"
	"github.com/lwbio/kit/authz/internal/declaration"
)

// Server compiles linked declarations when the middleware is constructed.
// Omitting the policy only supports public and login-only methods.
func Server(policies ...*Policy) middleware.Middleware {
	p := new(Policy)
	if len(policies) > 1 || len(policies) == 1 && policies[0] == nil {
		panic("authz: expected at most one non-nil policy")
	}
	if len(policies) == 1 {
		p = policies[0]
	}
	ops := p.ops
	if ops == nil {
		ops = p.compile()
	}
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			tr, ok := transport.FromServerContext(ctx)
			if !ok || tr.Operation() == "" {
				return nil, forbidden()
			}
			a, ok := auth.AuthenticationFromContext(ctx)
			if !ok {
				return nil, unauthorized()
			}
			op := tr.Operation()
			rule, known := ops[op]
			if err := p.authorize(ctx, a, op, rule, known); err != nil {
				return nil, err
			}
			return next(ctx, req)
		}
	}
}

func (p *Policy) authorize(ctx context.Context, a auth.Authentication, op string, rule declaration.OperationPolicy, known bool) error {
	switch a.Kind {
	case auth.KindService, auth.KindDelegated:
		if len(p.services) > 0 {
			svc, _, ok := strings.Cut(strings.TrimPrefix(op, "/"), "/")
			if !ok || !slices.Contains(p.services, svc) {
				return forbidden()
			}
		}
		allowed, err := decide(ctx, p.service, DecisionRequest{"service:" + a.Service.ID, op, "invoke"})
		if err != nil {
			return err
		}
		if !allowed {
			return forbidden()
		}
		if !rule.RequireUser {
			if !known || a.Kind == auth.KindDelegated {
				return forbidden()
			}
			return nil
		}
		if a.Kind != auth.KindDelegated {
			return unauthorized()
		}
	case auth.KindAnonymous, auth.KindUser:
		switch op {
		case av1.OperationLoginServiceLogin, av1.OperationLoginServiceCallback, av1.OperationLoginServiceBackchannelLogout, av1.OperationSessionServiceLogout:
			return nil
		case av1.OperationSessionServiceLogoutAll, av1.OperationSessionServiceMe:
			known = true
		}
		if !known {
			return v1.ErrorMissingPolicy("operation has no access policy")
		}

		if !p.anonymous[op] && a.Kind == auth.KindAnonymous {
			return unauthorized()
		}
	default:
		return forbidden()
	}

	return p.checkPermissions(ctx, a.User.UserID, rule)
}

func (p *Policy) checkPermissions(ctx context.Context, id string, rule declaration.OperationPolicy) error {
	codes := rule.Permissions
	if len(codes) == 0 {
		return nil
	}
	if id == "" {
		return unauthorized()
	}
	if len(codes) == 1 {
		return p.Require(ctx, codes[0])
	}
	allowed, err := p.CheckManyForUser(ctx, id, codes)
	if err != nil {
		return err
	}
	if rule.Match == authzpb.Match_ALL && slices.Contains(allowed, false) || !slices.Contains(allowed, true) {
		return forbidden()
	}
	return nil
}
