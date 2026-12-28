package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/transport"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	v1 "github.com/lwbio/kit/auth/api/v1"
	"github.com/lwbio/kit/auth/internal/failure"
	"github.com/lwbio/kit/auth/provider"
	"github.com/lwbio/kit/internal/rpcidentity"
)

type TokenVerifier = provider.TokenVerifier
type ServiceTokenVerifier interface {
	VerifyService(context.Context, string) (Service, error)
}

type SessionResolver interface {
	Resolve(context.Context, *http.Request) (*Identity, error)
}

type server struct {
	actorMapper     ActorMapper
	mapper          IdentityMapper
	userVerifier    TokenVerifier
	serviceVerifier ServiceTokenVerifier
	resolver        SessionResolver
	delegated       DelegatedVerifier
}

type Option func(*server) error

func WithSession(r SessionResolver) Option {
	return func(c *server) error {
		if r == nil || c.resolver != nil {
			return errors.New("auth: nil or duplicate session resolver")
		}
		c.resolver = r
		return nil
	}
}

func WithIdentityMapper(m IdentityMapper) Option {
	return func(c *server) error {
		if m == nil || c.mapper != nil {
			return errors.New("auth: nil or duplicate identity mapper")
		}
		c.mapper = m
		return nil
	}
}

func WithActorMapper(m ActorMapper) Option {
	return func(c *server) error {
		if m == nil || c.actorMapper != nil {
			return errors.New("auth: nil or duplicate actor mapper")
		}
		c.actorMapper = m
		return nil
	}
}

func WithBearer(v TokenVerifier) Option {
	return func(c *server) error {
		if v == nil || c.userVerifier != nil {
			return errors.New("auth: nil or duplicate user verifier")
		}
		c.userVerifier = v
		return nil
	}
}

func WithService(v ServiceTokenVerifier) Option {
	return func(c *server) error {
		if v == nil || c.serviceVerifier != nil {
			return errors.New("auth: nil or duplicate service verifier")
		}
		c.serviceVerifier = v
		return nil
	}
}

func unauthorized() error {
	return v1.ErrorUnauthenticated("valid credentials required")
}

func authFailure() error { return v1.ErrorAuthUnavailable("authentication unavailable") }

func bearer(h transport.Header) (string, error) {
	values := h.Values("authorization")
	if len(values) == 0 {
		return "", nil
	}
	if len(values) == 1 {
		scheme, token, ok := strings.Cut(values[0], " ")
		if ok && token != "" && strings.EqualFold(scheme, "bearer") {
			return token, nil
		}
	}
	return "", unauthorized()
}

// Server authenticates exactly one inbound role. Anonymous user requests are
// represented explicitly. Application access requirements belong to authz.
func Server(opts ...Option) middleware.Middleware {
	a := new(server)
	for _, o := range opts {
		if o == nil {
			panic("auth: nil server option")
		}
		if err := o(a); err != nil {
			panic(err)
		}
	}
	if a.mapper == nil {
		a.mapper = provider.DefaultIdentity
	}
	user := a.userVerifier != nil || a.resolver != nil
	if user == (a.serviceVerifier != nil) || user && a.delegated != nil {
		panic("auth: configure one inbound role")
	}
	authenticate := a.authenticateService
	if user {
		authenticate = a.authenticateUser
	}
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			tr, ok := transport.FromServerContext(ctx)
			if !ok {
				return nil, authFailure()
			}
			p, err := authenticate(ctx, tr)
			if err != nil {
				return nil, err
			}
			return next(context.WithValue(ctx, identityKey{}, p), req)
		}
	}
}

func (a *server) authenticateUser(ctx context.Context, tr transport.Transporter) (principal, error) {
	p := principal{kind: KindAnonymous}
	if h, ok := tr.(khttp.ResponseTransporter); ok {
		h.Response().Header().Set("Cache-Control", "private, no-store")
	}
	sessionOnly := false
	switch tr.Operation() {
	case v1.OperationLoginServiceCallback, v1.OperationLoginServiceBackchannelLogout:
		return p, nil
	case v1.OperationSessionServiceLogout, v1.OperationSessionServiceLogoutAll, v1.OperationSessionServiceMe, v1.OperationLoginServiceLogin:
		sessionOnly = true
	}
	r, web := khttp.RequestFromServerContext(ctx)
	var app, token string
	var err error
	if !sessionOnly {
		token, err = bearer(tr.RequestHeader())
		if err != nil {
			return p, err
		}
	}
	if token != "" {
		if web && a.resolver != nil {
			var present bool
			if c, ok := a.resolver.(interface{ HasSession(*http.Request) bool }); ok {
				present = c.HasSession(r)
			} else {
				u, e := a.resolver.Resolve(ctx, r)
				if e != nil {
					return p, failure.Public(e)
				}
				present = u != nil
			}
			if present {
				return p, v1.ErrorAmbiguousCredentials("choose one user credential")
			}
		}
		if a.userVerifier == nil {
			return p, unauthorized()
		}
		raw, e := a.userVerifier.Verify(ctx, token)
		if e != nil {
			return p, failure.Public(e)
		}
		if raw == nil || raw.Subject == "" {
			return p, unauthorized()
		}
		p.user, err = a.mapper(ctx, *raw)
		if err != nil {
			return p, failure.Public(err)
		}
		p.raw = token
		app, _ = raw.Claims["azp"].(string)
	} else if web && a.resolver != nil {
		u, e := a.resolver.Resolve(ctx, r)
		if e != nil {
			return p, failure.Public(e)
		}
		if u == nil {
			return p, nil
		}
		p.user = *u
		if c, ok := a.resolver.(interface{ AppID() string }); ok {
			app = c.AppID()
		}
	} else {
		return p, nil
	}
	if p.user.UserID == "" {
		return p, unauthorized()
	}
	p.kind = KindUser
	p.actor, err = a.userActor(ctx, p.user, app)
	if err != nil {
		return p, failure.Public(err)
	}
	return p, nil
}

type DelegatedVerifier interface {
	VerifyDelegated(context.Context, string, Service) (*Principal, error)
}

func WithDelegatedVerifier(v DelegatedVerifier) Option {
	return func(s *server) error {
		if s.delegated != nil || v == nil {
			return errors.New("auth: invalid delegation verifier")
		}
		s.delegated = v
		return nil
	}
}

func (a *server) authenticateService(ctx context.Context, tr transport.Transporter) (principal, error) {
	p := principal{kind: KindService}
	raw, err := bearer(tr.RequestHeader())
	if err != nil || raw == "" {
		return p, unauthorized()
	}
	svc, err := a.serviceVerifier.VerifyService(ctx, raw)
	if err != nil {
		return p, failure.Public(err)
	}
	if !ServiceActor(svc.ID).Valid() {
		return p, unauthorized()
	}
	p.service = svc
	headers := tr.RequestHeader().Values(rpcidentity.Header)
	if info, _ := rpcidentity.Lookup(tr.Operation()); info.RequireUser {
		if a.delegated == nil || len(headers) != 1 || !strings.HasPrefix(headers[0], "Bearer ") {
			return p, unauthorized()
		}
		p.raw = strings.TrimPrefix(headers[0], "Bearer ")
		if p.raw == "" {
			return p, unauthorized()
		}
		u, err := a.delegated.VerifyDelegated(ctx, p.raw, svc)
		if err != nil {
			return p, failure.Public(err)
		}
		if u == nil || u.Subject == "" {
			return p, unauthorized()
		}
		p.user, err = a.mapper(ctx, *u)
		if err != nil {
			return p, failure.Public(err)
		}
		if p.user.UserID == "" {
			return p, unauthorized()
		}
		p.kind = KindDelegated
	} else if len(headers) > 0 {
		return p, unauthorized()
	}
	if values := tr.RequestHeader().Values(ActorHeader); len(values) > 0 {
		actor, ok := ParseActor(values[0])
		if len(values) != 1 || !ok {
			return p, v1.ErrorInvalidActor("invalid actor metadata")
		}
		p.actor = actor
	}
	return p, nil
}
