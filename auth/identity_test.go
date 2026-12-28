package auth

import (
	"context"
	"testing"

	"github.com/lwbio/kit/auth/internal/identityctx"
)

func TestExplicitActor(t *testing.T) {
	caller := Service{ID: "svc"}
	forwarded := ServiceActor("svc", WithActorTenantID("tenant"))
	user := Identity{UserID: "alice", DisplayName: "Alice"}
	for _, tc := range []struct {
		name string
		p    principal
		want Actor
	}{
		{"empty", principal{}, Actor{}},
		{"caller only", principal{service: caller}, Actor{}},
		{"same service forwarded", principal{service: caller, actor: forwarded}, forwarded},
		{"authenticated user", principal{user: user}, UserActor("alice", WithActorName("Alice"))},
		{"mapped user", principal{user: user, actor: UserActor("alice", WithActorAppID("app"))}, UserActor("alice", WithActorAppID("app"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.WithValue(t.Context(), identityKey{}, tc.p)
			if got, ok := ExplicitActorFromContext(ctx); got != tc.want || ok != tc.want.Valid() {
				t.Fatalf("explicit actor: %+v, %v", got, ok)
			}
			want := tc.want
			if !want.Valid() && tc.p.service.ID != "" {
				want = ServiceActor(tc.p.service.ID)
			}
			if got, ok := ActorFromContext(ctx); got != want || ok != want.Valid() {
				t.Fatalf("resolved actor: %+v, %v", got, ok)
			}
		})
	}
}

func TestClearPrincipal(t *testing.T) {
	p := principal{user: Identity{UserID: "alice"}, actor: UserActor("alice"), service: Service{ID: "svc"}, kind: KindDelegated}
	ctx := context.WithValue(t.Context(), identityKey{}, p)
	if current(identityctx.Clear(ctx)) != (principal{}) || current(ctx) != p {
		t.Fatal("principal was retained or parent changed")
	}
}

func TestAuditActorDoesNotAuthenticate(t *testing.T) {
	ctx := WithActor(t.Context(), UserActor("alice"))
	if _, ok := AuthenticationFromContext(ctx); ok {
		t.Fatal("audit identity authenticated")
	}
	ctx = context.WithValue(ctx, identityKey{}, principal{kind: KindAnonymous})
	if r, ok := AuthenticationFromContext(ctx); !ok || r.Kind != KindAnonymous {
		t.Fatal("anonymous request lost")
	}
}
