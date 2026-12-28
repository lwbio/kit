package auth_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/lwbio/kit/auth"
	authjwt "github.com/lwbio/kit/auth/jwt"
	"github.com/lwbio/kit/authz"
	"github.com/lwbio/kit/authz/casbin"
)

func TestServiceACLRefresh(t *testing.T) {
	var mode atomic.Int32
	source := func(context.Context) (casbin.PolicySnapshot, error) {
		target := "storage-service"
		switch mode.Load() {
		case 1:
			target = "other-service"
		case 2:
			return casbin.PolicySnapshot{}, nil
		}
		return casbin.PolicySnapshot{Rules: []casbin.Rule{{Subject: "service:caller", Object: target, Action: "invoke"}}}, nil
	}
	newAuth := func() (*casbin.Engine, error) {
		return casbin.NewServiceACL(t.Context(), "storage-service", source, casbin.WithRefreshInterval(10*time.Millisecond), casbin.WithMaxStaleness(500*time.Millisecond))
	}
	mode.Store(1)
	if bad, err := newAuth(); err == nil {
		bad.Close()
		t.Fatal("accepted invalid initial ACL")
	}
	mode.Store(0)
	a, err := newAuth()
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	srv := probeHTTP(middleware.Chain(auth.Server(auth.WithService(customVerifier{})), authz.Server(authz.NewPolicy(authz.WithServiceEnforcer(a)))))
	status := func(token string) int {
		req := httptest.NewRequest("GET", "/raw", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		out := httptest.NewRecorder()
		srv.ServeHTTP(out, req)
		return out.Code
	}
	wait := func(condition func() bool) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for !condition() {
			if time.Now().After(deadline) {
				t.Fatalf("ready=%v last=%v status=%d", a.Ready(), a.LastError(), status("caller"))
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	if status("caller") != 200 || status("denied") != 403 {
		t.Fatal("incorrect ACL decision")
	}
	mode.Store(1)
	wait(func() bool { return a.LastError() != nil })
	if status("caller") != 200 {
		t.Fatal("bad update replaced valid ACL")
	}
	wait(func() bool { return !a.Ready() && status("caller") == 503 })
	mode.Store(2)
	wait(func() bool { return a.Ready() && status("caller") == 403 })
	mode.Store(0)
	wait(func() bool { return status("caller") == 200 })
}

func TestMachineTokenLifetime(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	jwks := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: "machine", Use: "sig", Algorithm: "RS256"}}})
	}))
	defer jwks.Close()
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, (&jose.SignerOptions{}).WithHeader("kid", "machine"))
	if err != nil {
		t.Fatal(err)
	}
	a, err := authjwt.NewServiceVerifier(authjwt.ServiceConfig{
		JWTConfig: authjwt.JWTConfig{Issuer: "issuer", Audience: "api", JWKSURL: jwks.URL}, IDClaim: "name", MachineClaim: "type", MachineValue: "application", MaxTokenLifetime: 5 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := probeHTTP(auth.Server(auth.WithService(a)))
	now := time.Now().Truncate(time.Second)
	for _, tc := range []struct {
		iat  *jwt.NumericDate
		ttl  time.Duration
		want int
	}{
		{jwt.NewNumericDate(now), 300 * time.Second, 200},
		{jwt.NewNumericDate(now), 301 * time.Second, 401},
		{nil, time.Minute, 401},
		{jwt.NewNumericDate(now), 0, 401},
	} {
		raw, err := jwt.Signed(signer).Claims(jwt.Claims{Issuer: "issuer", Subject: "sub", Audience: jwt.Audience{"api"}, IssuedAt: tc.iat, Expiry: jwt.NewNumericDate(now.Add(tc.ttl))}).Claims(map[string]any{"name": "caller", "type": "application"}).Serialize()
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest("GET", "/raw", nil)
		req.Header.Set("Authorization", "Bearer "+raw)
		out := httptest.NewRecorder()
		srv.ServeHTTP(out, req)
		if out.Code != tc.want {
			t.Errorf("iat=%v ttl=%v: got %d want %d", tc.iat, tc.ttl, out.Code, tc.want)
		}
	}
}
