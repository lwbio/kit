package auth

import (
	"context"
	"encoding/base64"
	"strings"
	"unicode"
	"unicode/utf8"

	v1 "github.com/lwbio/kit/auth/api/v1"
	"github.com/lwbio/kit/auth/provider"
	"github.com/lwbio/kit/auth/session"
	"github.com/lwbio/kit/pubsub"
	"google.golang.org/protobuf/proto"
)

type Identity = provider.Identity
type Principal = provider.Principal
type IdentityMapper = provider.IdentityMapper
type Service struct{ ID string }
type ActorType string

const (
	ActorUser    ActorType = "user"
	ActorService ActorType = "service"
	ActorSystem  ActorType = "system"
	ActorHeader            = pubsub.ActorHeader
)

// Actor is an audit snapshot, never an authorization credential.
type Actor struct {
	Type                      ActorType
	ID, Name, TenantID, AppID string
}

type ActorMapper interface {
	MapActor(context.Context, Identity) (Actor, error)
}

type ActorOption func(*Actor)

func WithActorName(v string) ActorOption     { return func(a *Actor) { a.Name = v } }
func WithActorAppID(v string) ActorOption    { return func(a *Actor) { a.AppID = v } }
func WithActorTenantID(v string) ActorOption { return func(a *Actor) { a.TenantID = v } }
func actorOf(kind ActorType, id string, opts []ActorOption) Actor {
	var a Actor
	for _, o := range opts {
		o(&a)
	}
	a.Type = kind
	a.ID = id
	return a
}

func UserActor(id string, opts ...ActorOption) Actor    { return actorOf(ActorUser, id, opts) }
func ServiceActor(id string, opts ...ActorOption) Actor { return actorOf(ActorService, id, opts) }
func SystemActor(id string, opts ...ActorOption) Actor  { return actorOf(ActorSystem, id, opts) }
func (a Actor) Valid() bool {
	if a.Type != ActorUser && a.Type != ActorService && a.Type != ActorSystem || a.ID == "" || strings.TrimSpace(a.ID) != a.ID {
		return false
	}
	for _, s := range []string{a.ID, a.Name, a.TenantID, a.AppID} {
		if len(s) > 512 || !utf8.ValidString(s) || strings.IndexFunc(s, unicode.IsControl) >= 0 {
			return false
		}
	}
	return true
}

// String is for logs only.
func (a Actor) String() string {
	if !a.Valid() {
		return ""
	}
	return string(a.Type) + ":" + a.ID
}

func (a Actor) Encode() string {
	if !a.Valid() {
		return ""
	}
	data, err := proto.Marshal(&v1.Actor{Type: string(a.Type), Id: a.ID, Name: a.Name, TenantId: a.TenantID, AppId: a.AppID})
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(data)
}

func ParseActor(raw string) (Actor, bool) {
	if len(raw) == 0 || len(raw) > 3072 {
		return Actor{}, false
	}
	data, err := base64.RawURLEncoding.Strict().DecodeString(raw)
	var msg v1.Actor
	if err != nil || proto.Unmarshal(data, &msg) != nil {
		return Actor{}, false
	}
	a := Actor{ActorType(msg.Type), msg.Id, msg.Name, msg.TenantId, msg.AppId}
	if !a.Valid() {
		return Actor{}, false
	}
	return a, true
}

type identityKey struct{}
type principal struct {
	user    Identity
	service Service
	actor   Actor
	session *session.Record
}

func current(ctx context.Context) principal { p, _ := ctx.Value(identityKey{}).(principal); return p }
func FromContext(ctx context.Context) (Identity, bool) {
	u := current(ctx).user
	return u, u.UserID != ""
}

func ServiceFromContext(ctx context.Context) (Service, bool) {
	s := current(ctx).service
	return s, s.ID != ""
}

func ActorFromContext(ctx context.Context) (Actor, bool) {
	p := current(ctx)
	if p.actor.Valid() {
		return p.actor, true
	}
	if p.user.UserID != "" {
		return UserActor(p.user.UserID, WithActorName(p.user.DisplayName)), true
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

func (a *Auth) userActor(ctx context.Context, user Identity, app string) (Actor, error) {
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

func Publisher() pubsub.PublisherMiddleware {
	return func(next pubsub.PublishHandler) pubsub.PublishHandler {
		return func(ctx context.Context, req pubsub.Publication) error {
			delete(req.Headers, ActorHeader)
			if a, ok := ActorFromContext(ctx); ok {
				if req.Headers == nil {
					req.Headers = map[string]any{}
				}
				req.Headers[ActorHeader] = a.Encode()
			}
			return next(ctx, req)
		}
	}
}

func Subscriber() pubsub.Middleware {
	return func(next pubsub.Handler) pubsub.Handler {
		return func(ctx context.Context, m pubsub.Message) error {
			var a Actor
			if raw, present := m.Headers[ActorHeader]; present {
				s, _ := raw.(string)
				var ok bool
				a, ok = ParseActor(s)
				if !ok {
					return v1.ErrorInvalidActor("invalid actor metadata")
				}
			}
			return next(context.WithValue(ctx, identityKey{}, principal{actor: a}), m)
		}
	}
}
