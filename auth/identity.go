package auth

import (
	"context"

	"github.com/lwbio/kit/auth/identity"
	"github.com/lwbio/kit/auth/internal/identityctx"
	"github.com/lwbio/kit/auth/provider"
)

type Identity = identity.Identity
type Principal = identity.Principal
type Service = identity.Service
type IdentityMapper = identity.IdentityMapper
type Subject = identity.Subject

type Kind uint8

const (
	KindUnknown Kind = iota
	KindAnonymous
	KindUser
	KindService
	KindDelegated
)

type Authentication struct {
	Kind    Kind
	User    Identity
	Service Service
	Actor   Actor
}

// AuthenticationFromContext returns a copy of the verified request identity.
// A standalone audit actor never establishes an authentication result.
func AuthenticationFromContext(ctx context.Context) (Authentication, bool) {
	p := current(ctx)
	if p.kind == KindUnknown {
		return Authentication{}, false
	}
	actor, _ := ActorFromContext(ctx)
	return Authentication{p.kind, p.user, p.service, actor}, true
}

type identityKey = identityctx.Key
type principal struct {
	kind    Kind
	raw     string
	user    Identity
	service Service
	actor   Actor
}

func current(ctx context.Context) principal { p, _ := ctx.Value(identityKey{}).(principal); return p }
func UserFromContext(ctx context.Context) (Identity, bool) {
	u := current(ctx).user
	return u, u.UserID != ""
}

func ServiceFromContext(ctx context.Context) (Service, bool) {
	s := current(ctx).service
	return s, s.ID != ""
}

// ExplicitActorFromContext returns an authenticated user, propagated actor or
// task actor. It does not infer an actor from the calling service.
func ExplicitActorFromContext(ctx context.Context) (Actor, bool) {
	return current(ctx).explicitActor()
}

func (p principal) explicitActor() (Actor, bool) {
	if p.actor.Valid() {
		return p.actor, true
	}
	if p.user.UserID != "" {
		return UserActor(p.user.UserID, WithActorName(p.user.DisplayName)), true
	}
	return Actor{}, false
}

// ActorFromContext falls back to the authenticated caller for service operations.
func ActorFromContext(ctx context.Context) (Actor, bool) {
	p := current(ctx)
	if a, ok := p.explicitActor(); ok {
		return a, true
	}
	if p.service.ID != "" {
		return ServiceActor(p.service.ID), true
	}
	return Actor{}, false
}

// WithActor seeds a background task without replacing an authenticated user or upstream actor.
func WithActor(ctx context.Context, actor Actor) context.Context {
	p := current(ctx)
	if p.user.UserID != "" || p.actor.Valid() || !actor.Valid() {
		return ctx
	}
	p.actor = actor
	return context.WithValue(ctx, identityKey{}, p)
}

func (a *server) userActor(ctx context.Context, user Identity, app string) (Actor, error) {
	actor := UserActor(user.UserID, WithActorName(user.DisplayName), WithActorAppID(app))
	if a.actorMapper != nil {
		mapped, err := a.actorMapper.MapActor(ctx, user)
		if err != nil {
			return Actor{}, err
		}
		if mapped.Name != "" {
			actor.Name = mapped.Name
		}
		if mapped.AppID != "" {
			actor.AppID = mapped.AppID
		}
		actor.TenantID = mapped.TenantID
	}
	if !actor.Valid() {
		return Actor{}, provider.ErrInvalid
	}
	return actor, nil
}
