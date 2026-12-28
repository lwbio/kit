package session_test

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/lwbio/kit/auth/identity"
	"github.com/lwbio/kit/auth/session"
	"github.com/lwbio/kit/auth/store/memory"
	redisstore "github.com/lwbio/kit/auth/store/redis"
	"github.com/redis/go-redis/v9"
)

func TestIssuerIsolation(t *testing.T) {
	testIsolation(t, memory.NewStore())
}

func TestRedisIssuerIsolation(t *testing.T) {
	addr := os.Getenv("KIT_AUTH_TEST_REDIS")
	if addr == "" {
		t.Skip("set KIT_AUTH_TEST_REDIS for Redis integration")
	}
	db := redis.NewClient(&redis.Options{Addr: addr})
	defer db.Close()
	testIsolation(t, redisstore.NewStore(db))
}

func testIsolation(t *testing.T, store session.Store) {
	ctx := t.Context()
	m, e := session.New(ctx, store, session.WithAppID(rand.Text()), session.WithoutUserStatusCheck())
	if e != nil {
		t.Fatal(e)
	}
	defer m.Close()
	create := func(issuer string) string {
		k, e := m.Create(ctx, session.Input{Identity: identity.Identity{UserID: "1"}, Subject: identity.Subject{Issuer: issuer, ID: "1"}, ProviderSID: "same"})
		if e != nil {
			t.Fatal(e)
		}
		return k
	}
	a, b := create("a"), create("b")
	if e = m.Logout(ctx, identity.LogoutEvent{Issuer: "a", SessionID: "same", TokenID: "logout"}); e != nil {
		t.Fatal(e)
	}
	for k, want := range map[string]bool{a: false, b: true} {
		if r, e := m.Restore(ctx, k); e != nil || (r != nil) != want {
			t.Fatalf("restore %v %v", r, e)
		}
	}
}

type account struct{ state identity.UserStatus }

func (a *account) UserStatus(context.Context, identity.Subject) (identity.UserStatus, error) {
	return a.state, nil
}

func TestStatusRecoveryAndRevocation(t *testing.T) {
	a := &account{identity.StatusActive}
	m, err := session.New(t.Context(), memory.NewStore(), session.WithAppID("app"), session.WithUserStatusProvider(a), session.WithStatusCheckInterval(time.Millisecond), session.WithStatusMaxStaleness(time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	key, err := m.Create(t.Context(), session.Input{Identity: identity.Identity{UserID: "alice"}})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Millisecond)
	a.state = identity.StatusUnknown
	if _, err := m.Restore(t.Context(), key); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatal(err)
	}
	a.state = identity.StatusActive
	if r, err := m.Restore(t.Context(), key); err != nil || r == nil {
		t.Fatal(r, err)
	}
	time.Sleep(3 * time.Millisecond)
	a.state = identity.StatusDisabled
	if _, err := m.Restore(t.Context(), key); !errors.Is(err, session.ErrDisabled) {
		t.Fatal(err)
	}
	if r, err := m.Restore(t.Context(), key); err != nil || r != nil {
		t.Fatal(r, err)
	}
}
