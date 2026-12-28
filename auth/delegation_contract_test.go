package auth_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"github.com/lwbio/kit/auth"
	v1 "github.com/lwbio/kit/auth/api/v1"
	"github.com/lwbio/kit/auth/delegation"
	authjwt "github.com/lwbio/kit/auth/jwt"
	"github.com/lwbio/kit/authz"
	pb "github.com/lwbio/kit/internal/testpb"
)

func TestDelegatedServiceIdentity(t *testing.T) {
	key, e := rsa.GenerateKey(rand.Reader, 2048)
	if e != nil {
		t.Fatal(e)
	}
	keys := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: "test", Use: "sig", Algorithm: "RS256"}}})
	}))
	defer keys.Close()
	signer, e := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, (&jose.SignerOptions{}).WithHeader("kid", "test"))
	if e != nil {
		t.Fatal(e)
	}
	token := func(aud string, extra map[string]any) string {
		raw, e := jwt.Signed(signer).Claims(jwt.Claims{Issuer: "issuer", Subject: "uid", Audience: jwt.Audience{aud}, IssuedAt: jwt.NewNumericDate(time.Now()), Expiry: jwt.NewNumericDate(time.Now().Add(time.Minute))}).Claims(extra).Serialize()
		if e != nil {
			t.Fatal(e)
		}
		return raw
	}
	cfg := authjwt.JWTConfig{Issuer: "issuer", Audience: "api", JWKSURL: keys.URL}
	a, e := authjwt.NewServiceVerifier(authjwt.ServiceConfig{JWTConfig: cfg, MachineClaim: "type", MachineValue: "application", IDClaim: "name"})
	if e != nil {
		t.Fatal(e)
	}
	verifier, e := authjwt.NewVerifier(cfg)
	if e != nil {
		t.Fatal(e)
	}
	serviceOK, userOK := true, true
	policy := authz.NewPolicy(authz.WithServiceEnforcer(authz.AuthorizerFunc(func(_ context.Context, r authz.DecisionRequest) (bool, error) {
		return serviceOK && r.Subject == "service:bff", nil
	})), authz.WithUserEnforcer(authz.AuthorizerFunc(func(_ context.Context, r authz.DecisionRequest) (bool, error) {
		return userOK && r.Subject == "user:uid" && r.Object == "order" && r.Action == "refund", nil
	})))
	srv := khttp.NewServer(khttp.Middleware(auth.Server(auth.WithService(a), delegation.WithVerifier(verifier)), authz.Server(policy)))
	srv.Route("/").GET("/test", func(c khttp.Context) error {
		khttp.SetOperation(c, pb.DelegatedService_Refund_FullMethodName)
		reply, e := c.Middleware(func(ctx context.Context, _ any) (any, error) {
			u, ok := auth.UserFromContext(ctx)
			if !ok || u.TenantID != "org" || u.UserID != "uid" {
				t.Error("unexpected user", u)
			}
			return &v1.MeReply{UserId: u.UserID}, nil
		})(c, nil)
		if e != nil {
			return e
		}
		return c.Result(200, reply)
	})
	machine := token("api", map[string]any{"type": "application", "name": "bff", "azp": "machine"})
	for _, tc := range []struct {
		org, actor, aud string
		valid           bool
	}{{"org", "machine", "api", true}, {"", "machine", "api", false}, {"org", "other", "api", false}, {"org", "machine", "elsewhere", false}} {
		user := token(tc.aud, map[string]any{"owner": tc.org, "tokenType": "access-token", "act": map[string]string{"client_id": tc.actor}})
		req := httptest.NewRequest("GET", "/test", nil)
		req.Header.Set("Authorization", "Bearer "+machine)
		req.Header.Set("X-User-Authorization", "Bearer "+user)
		out := httptest.NewRecorder()
		srv.ServeHTTP(out, req)
		if tc.valid && out.Code != 200 || !tc.valid && out.Code != 401 && out.Code != 403 {
			t.Error(tc, out.Code)
		}
	}
	for _, tc := range []struct {
		svc, user, missing bool
		want               int
	}{{false, true, false, 403}, {true, false, false, 403}, {true, true, true, 401}} {
		serviceOK, userOK = tc.svc, tc.user
		req := httptest.NewRequest("GET", "/test", nil)
		req.Header.Set("Authorization", "Bearer "+machine)
		if !tc.missing {
			req.Header.Set("X-User-Authorization", "Bearer "+token("api", map[string]any{"owner": "org", "tokenType": "access-token", "act": map[string]string{"client_id": "machine"}}))
		}
		out := httptest.NewRecorder()
		srv.ServeHTTP(out, req)
		if out.Code != tc.want {
			t.Fatal(tc, out.Code)
		}
	}
	cfg.Shared = true
	v, e := authjwt.NewVerifier(cfg)
	if e != nil {
		t.Fatal(e)
	}
	claims := map[string]any{"owner": "org", "tokenType": "access-token", "azp": "api"}
	if _, e = v.Verify(t.Context(), token("api-org-org", claims)); e != nil {
		t.Fatal(e)
	}
	if _, e = v.Verify(t.Context(), token("api-org-elsewhere", claims)); e == nil {
		t.Fatal("wrong org audience")
	}
}
