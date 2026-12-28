package authz_test

import (
	"context"
	"net/http/httptest"
	"testing"

	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"github.com/lwbio/kit/auth"
	demo "github.com/lwbio/kit/auth/examples/casdoor/api"
	"github.com/lwbio/kit/auth/provider"
	"github.com/lwbio/kit/authz"
)

type tokens struct{}

func (tokens) Verify(_ context.Context, raw string) (*auth.Principal, error) {
	if raw != "alice" {
		return nil, provider.ErrInvalid
	}
	return &auth.Principal{Subject: "alice"}, nil
}

type storefront struct{}

func (storefront) Read(context.Context, *demo.StockRequest) (*demo.StockReply, error) {
	return &demo.StockReply{}, nil
}

func (storefront) PreviewWrite(context.Context, *demo.StockRequest) (*demo.StockReply, error) {
	return &demo.StockReply{}, nil
}

func TestUserPolicy(t *testing.T) {
	for _, tc := range []struct {
		token          string
		allow, backend bool
		status         int
	}{
		{"", true, true, 401}, {"invalid", true, true, 401}, {"alice", true, true, 200}, {"alice", false, true, 403}, {"alice", true, false, 503},
	} {
		policy := authz.NewPolicy()
		if tc.backend {
			policy = authz.NewPolicy(authz.WithUserEnforcer(authz.AuthorizerFunc(func(ctx context.Context, r authz.DecisionRequest) (bool, error) {
				if r.Subject != "user:alice" || r.Object != "stock" || r.Action != "read" {
					t.Fatal(r)
				}
				return tc.allow, nil
			})))
		}
		srv := khttp.NewServer(khttp.Middleware(auth.Server(auth.WithBearer(tokens{})), authz.Server(policy)))
		demo.RegisterStorefrontHTTPServer(srv, storefront{})
		req := httptest.NewRequest("GET", "/api/stock", nil)
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		out := httptest.NewRecorder()
		srv.ServeHTTP(out, req)
		if out.Code != tc.status {
			t.Fatalf("%+v got %d %s", tc, out.Code, out.Body)
		}
	}
}

func TestServiceScope(t *testing.T) {
	for _, tc := range []struct {
		name          string
		count, status int
	}{
		{"example.auth.v1.Inventory", 0, 403}, {"example.auth.v1.Storefront", 2, 200},
	} {
		p := authz.NewPolicy(authz.WithServices(tc.name), authz.WithUserEnforcer(authz.AuthorizerFunc(func(context.Context, authz.DecisionRequest) (bool, error) { return true, nil })))
		if got := p.PermissionCodes(); len(got) != tc.count {
			t.Fatal(got)
		}
		srv := khttp.NewServer(khttp.Middleware(auth.Server(auth.WithBearer(tokens{})), authz.Server(p)))
		demo.RegisterStorefrontHTTPServer(srv, storefront{})
		req := httptest.NewRequest("GET", "/api/stock", nil)
		req.Header.Set("Authorization", "Bearer alice")
		out := httptest.NewRecorder()
		srv.ServeHTTP(out, req)
		if out.Code != tc.status {
			t.Fatal(tc, out.Code)
		}
	}
	defer func() {
		if recover() == nil {
			t.Error("accepted unknown service")
		}
	}()
	authz.NewPolicy(authz.WithServices("missing.Service"))
}
