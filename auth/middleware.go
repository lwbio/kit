package auth

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/transport"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	v1 "github.com/lwbio/kit/auth/api/v1"
	"github.com/lwbio/kit/auth/authpb"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
)

func unauthorized() error {
	return v1.ErrorUnauthenticated("valid credentials required")
}

func forbidden() error { return v1.ErrorPermissionDenied("access denied") }
func unavailable() error {
	return v1.ErrorPolicyUnavailable("authorization unavailable")
}

func verificationError(err error) error {
	if errors.Is(err, errInvalid) {
		return unauthorized()
	}
	return authFailure()
}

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

// User authenticates BFF requests and checks the compiled method policy.
func (a *Auth) User() middleware.Middleware {
	return middleware.Chain(a.UserServer(), a.UserAuthorize())
}

func (a *Auth) Service() middleware.Middleware {
	if a.authenticationOnly {
		return a.ServiceServer()
	}
	return middleware.Chain(a.ServiceServer(), a.ServiceAuthorize())
}

func (a *Auth) UserServer() middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			tr, ok := transport.FromServerContext(ctx)
			if !ok || a.ctx.Err() != nil {
				return nil, unavailable()
			}
			p, ok := a.operations[tr.Operation()]
			if !ok {
				return nil, v1.ErrorMissingPolicy("operation has no access policy")
			}
			if h, ok := tr.(khttp.ResponseTransporter); ok {
				h.Response().Header().Set("Cache-Control", "private, no-store")
			}
			identity, err := a.authenticate(ctx, tr, p)
			if err != nil {
				return nil, err
			}
			if identity.user.UserID == "" && !p.Public {
				return nil, unauthorized()
			}
			return next(context.WithValue(ctx, identityKey{}, identity), req)
		}
	}
}

func (a *Auth) authenticate(ctx context.Context, tr transport.Transporter, p OperationPolicy) (principal, error) {
	var result principal
	if p.credential == credentialProtocol {
		return result, nil
	}
	r, web := khttp.RequestFromServerContext(ctx)
	var token, app string
	var err error
	if p.credential == credentialAuto {
		if web && len(tr.RequestHeader().Values("authorization")) > 0 {
			name, _ := a.names()
			if len(r.CookiesNamed(name)) != 0 {
				return result, v1.ErrorAmbiguousCredentials("choose one user credential")
			}
		}
		token, err = bearer(tr.RequestHeader())
		if err != nil {
			return result, err
		}
	}
	if token != "" {
		if a.user == nil {
			return result, unauthorized()
		}
		raw, e := a.user.Verify(ctx, token)
		if e != nil {
			return result, verificationError(e)
		}
		if raw == nil || raw.Subject == "" {
			return result, unauthorized()
		}
		result.user, err = a.mapper(ctx, *raw)
		if err != nil {
			return result, verificationError(err)
		}
		if result.user.UserID == "" {
			return result, unauthorized()
		}
		app, _ = raw.Claims["azp"].(string)
	} else if web {
		result.session, err = a.restore(ctx, r)
		if err != nil {
			return result, err
		}
		if result.session != nil {
			result.user = result.session.Identity
			if a.session != nil {
				app = a.session.AppID()
			}
		}
	}
	if result.user.UserID != "" {
		result.actor, err = a.userActor(ctx, result.user, app)
		if err != nil {
			return result, verificationError(err)
		}
	}
	return result, nil
}

func (a *Auth) UserAuthorize() middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			tr, ok := transport.FromServerContext(ctx)
			if !ok || a.ctx.Err() != nil {
				return nil, unavailable()
			}
			p, ok := a.operations[tr.Operation()]
			if !ok {
				return nil, forbidden()
			}
			user, loggedIn := FromContext(ctx)
			if !loggedIn && !p.Public {
				return nil, unauthorized()
			}
			if len(p.Permissions) > 0 {
				check, err := a.policy.decision()
				if err != nil {
					return nil, unavailable()
				}
				count := 0
				for _, code := range p.Permissions {
					allowed, err := checkUser(ctx, check, user.UserID, code)
					if err != nil {
						return nil, unavailable()
					}
					if allowed {
						count++
					}
				}
				if count == 0 || p.Match == authpb.Match_ALL && count < len(p.Permissions) {
					return nil, forbidden()
				}
			}
			return next(ctx, req)
		}
	}
}

func checkUser(ctx context.Context, check Authorizer, id, code string) (bool, error) {
	i := strings.LastIndexByte(code, '.')
	return check.Enforce(ctx, "user:"+id, code[:i], code[i+1:])
}

type cachedPermissions struct {
	codes    []string
	until    time.Time
	snapshot *snapshot
}

// GrantedPermissions caches only UI lists. Enforcement always consults the current backend.
func (a *Auth) GrantedPermissions(ctx context.Context, id string) ([]string, error) {
	if id == "" {
		return nil, unauthorized()
	}
	if a.ctx.Err() != nil {
		return nil, unavailable()
	}
	codes := a.Permissions()
	if len(codes) == 0 {
		return []string{}, nil
	}
	snapshot := a.policy.current.Load()
	check, err := a.policy.decision()
	if err != nil {
		return nil, unavailable()
	}
	a.mu.RLock()
	cached, ok := a.cache[id]
	a.mu.RUnlock()
	if ok && cached.snapshot == snapshot && time.Now().Before(cached.until) {
		return slices.Clone(cached.codes), nil
	}
	value, err, _ := a.lookups.Do(id, func() (any, error) {
		decisions, err := evaluate(ctx, check, id, codes)
		if err != nil || len(decisions) != len(codes) {
			return nil, unavailable()
		}
		out := make([]string, 0, len(codes))
		for i, allow := range decisions {
			if allow {
				out = append(out, codes[i])
			}
		}
		if a.cacheTTL > 0 {
			a.mu.Lock()
			if len(a.cache) >= 4096 {
				clear(a.cache)
			}
			a.cache[id] = cachedPermissions{out, time.Now().Add(a.cacheTTL), snapshot}
			a.mu.Unlock()
		}
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	return slices.Clone(value.([]string)), nil
}

func evaluate(ctx context.Context, check Authorizer, id string, codes []string) ([]bool, error) {
	if batch, ok := check.(BatchAuthorizer); ok {
		requests := make([]DecisionRequest, len(codes))
		for i, code := range codes {
			k := strings.LastIndexByte(code, '.')
			requests[i] = DecisionRequest{Subject: "user:" + id, Object: code[:k], Action: code[k+1:]}
		}
		return batch.BatchEnforce(ctx, requests)
	}
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(8)
	out := make([]bool, len(codes))
	for i, code := range codes {
		group.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			ok, e := checkUser(ctx, check, id, code)
			out[i] = ok
			return e
		})
	}
	return out, group.Wait()
}

func (a *Auth) ServiceServer() middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			tr, ok := transport.FromServerContext(ctx)
			if !ok || (a.service == nil && a.serviceVerifier == nil) || a.ctx.Err() != nil {
				return nil, unavailable()
			}
			raw, err := bearer(tr.RequestHeader())
			if err != nil || raw == "" {
				return nil, unauthorized()
			}
			var service Service
			if a.serviceVerifier != nil {
				service, err = a.serviceVerifier.VerifyService(ctx, raw)
				if err != nil {
					return nil, verificationError(err)
				}
			} else {
				subject, e := a.service.Verify(ctx, raw)
				if e != nil {
					return nil, verificationError(e)
				}
				if subject.Claims[a.callers.MachineClaim] != a.callers.MachineValue {
					return nil, unauthorized()
				}
				if a.callers.IDClaim != "" {
					service.ID, _ = subject.Claims[a.callers.IDClaim].(string)
				} else {
					service.ID = a.callers.Principals[subject.Subject]
				}
			}
			if !ServiceActor(service.ID).Valid() {
				return nil, unauthorized()
			}
			if check := a.callers.CheckActive; check != nil {
				if err := check(ctx, raw); err != nil {
					return nil, verificationError(err)
				}
			}
			p := principal{service: service}
			if values := tr.RequestHeader().Values(ActorHeader); len(values) > 0 {
				actor, valid := ParseActor(values[0])
				if !valid || len(values) != 1 {
					return nil, v1.ErrorInvalidActor("invalid actor metadata")
				}
				p.actor = actor
			}
			return next(context.WithValue(ctx, identityKey{}, p), req)
		}
	}
}

func (a *Auth) ServiceAuthorize() middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			tr, ok := transport.FromServerContext(ctx)
			if !ok || serviceOf(tr.Operation()) == "" {
				return nil, forbidden()
			}
			if a.authenticationOnly {
				return nil, forbidden()
			}
			service, ok := ServiceFromContext(ctx)
			if !ok || (a.service == nil && a.serviceVerifier == nil) {
				return nil, unauthorized()
			}
			check, err := a.policy.decision()
			if err != nil || a.ctx.Err() != nil {
				return nil, unavailable()
			}
			allowed, err := check.Enforce(ctx, "service:"+service.ID, tr.Operation(), "invoke")
			if err != nil {
				return nil, unavailable()
			}
			if !allowed {
				return nil, forbidden()
			}
			return next(ctx, req)
		}
	}
}

type authenticatedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *authenticatedStream) Context() context.Context { return s.ctx }

// StreamServerInterceptor runs once at stream creation after Kratos sets the transport.
func (a *Auth) StreamServerInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		chain := a.Service()
		if a.operations != nil {
			chain = a.User()
		}
		var handlerErr error
		_, err := chain(func(ctx context.Context, _ any) (any, error) {
			handlerErr = handler(srv, &authenticatedStream{ss, ctx})
			return nil, nil
		})(ss.Context(), nil)
		if err != nil {
			return kerrors.FromError(err).GRPCStatus().Err()
		}
		return handlerErr
	}
}
