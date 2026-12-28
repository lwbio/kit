package web_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"github.com/lwbio/kit/auth"
	"github.com/lwbio/kit/auth/login"
	"github.com/lwbio/kit/auth/provider"
	"github.com/lwbio/kit/auth/session"
	"github.com/lwbio/kit/auth/store/memory"
	"github.com/lwbio/kit/auth/web"
	"github.com/lwbio/kit/authz"
)

func TestLocalLogin(t *testing.T) {
	m, err := session.New(t.Context(), memory.NewStore(), session.WithAppID("app"), session.WithoutUserStatusCheck())
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	const origin = "https://example.org"
	w := web.NewSession(m, web.WithOrigin(origin))
	s := khttp.NewServer(khttp.Middleware(auth.Server(auth.WithSession(w)), authz.Server()))
	w.Register(s)
	s.Route("/").POST("/signin", func(c khttp.Context) error {
		return w.SignIn(c, auth.Identity{UserID: "alice"})
	})
	call := func(method, path, from string, cookie *http.Cookie, want int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, origin+path, strings.NewReader("{}"))
		r.Header.Set("Content-Type", "application/json")
		if from != "" {
			r.Header.Set("Origin", from)
		}
		if cookie != nil {
			r.AddCookie(cookie)
		}
		out := httptest.NewRecorder()
		s.ServeHTTP(out, r)
		if out.Code != want {
			t.Fatalf("%s: %d %s", path, out.Code, out.Body)
		}
		return out
	}
	call("GET", "/auth/me", "", nil, 401)
	call("POST", "/signin", "https://bad.org", nil, 403)
	out := call("POST", "/signin", origin, nil, 200)
	cookies := out.Result().Cookies()
	if len(cookies) != 1 {
		t.Fatal(cookies)
	}
	c := cookies[0]
	call("GET", "/auth/me", "", c, 200)
	call("POST", "/auth/logout", "https://bad.org", c, 403)
	call("POST", "/auth/logout", origin, c, 200)
	call("GET", "/auth/me", "", c, 401)
}

func TestBorrowedSession(t *testing.T) {
	m, err := session.New(t.Context(), memory.NewStore(), session.WithAppID("app"), session.WithoutUserStatusCheck())
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	origin := web.WithOrigin("https://example.org")
	s := khttp.NewServer()
	web.NewSession(m, origin, web.WithSingleLogout(new(login.Flow))).Register(s)
	if err := s.WalkRoute(func(r khttp.RouteInfo) error {
		switch r.Path {
		case "/auth/me", "/auth/logout", "/auth/logout-all":
		default:
			t.Error("unexpected route", r.Path)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, option := range []web.Option{web.WithAppID("ignored"), web.WithSessionOptions(session.WithMaxSessions(1)), web.WithLoginOptions(login.WithAppID("ignored")), web.WithoutUserStatusCheck()} {
		func() {
			defer func() {
				if recover() == nil {
					t.Error("accepted construction-only option")
				}
			}()
			web.NewSession(m, origin, option)
		}()
	}
}

type loginProvider struct{ state string }

func (*loginProvider) Issuer() string   { return "https://issuer.test" }
func (*loginProvider) ClientID() string { return "client" }
func (p *loginProvider) Authorize(_ context.Context, r provider.AuthorizationRequest) (string, error) {
	p.state = r.State
	return p.Issuer() + "/login", nil
}
func (p *loginProvider) Authenticate(ctx context.Context, _ provider.AuthenticationRequest) (*auth.Principal, error) {
	return p.Verify(ctx, "valid")
}
func (p *loginProvider) Verify(_ context.Context, token string) (*auth.Principal, error) {
	if token != "valid" {
		return nil, provider.ErrInvalid
	}
	return &auth.Principal{Issuer: p.Issuer(), Subject: "external"}, nil
}
func (*loginProvider) UserStatus(context.Context, provider.Subject) (provider.UserStatus, error) {
	return provider.StatusDisabled, nil
}

type activeAccounts struct{}

func (activeAccounts) UserStatus(context.Context, provider.Subject) (provider.UserStatus, error) {
	return provider.StatusActive, nil
}

func TestLoginAndBearerMapping(t *testing.T) {
	p := new(loginProvider)
	mapper := func(_ context.Context, u auth.Principal) (auth.Identity, error) {
		return auth.Identity{UserID: "local-" + u.Subject}, nil
	}
	opts := []web.Option{web.WithOrigin("https://app.test"), web.WithAppID("app"), web.WithLoginOptions(login.WithIdentityMapper(mapper)), web.WithSessionOptions(session.WithUserStatusProvider(activeAccounts{}))}
	for _, bad := range []web.Option{web.WithSessionOptions(session.WithAppID("other")), web.WithLoginOptions(login.WithAppID("other")), web.WithUserStatusProvider(p)} {
		if w, err := web.New(t.Context(), p, memory.NewStore(), append(opts, bad)...); err == nil {
			w.Close()
			t.Error("accepted conflicting option")
		}
	}
	w, err := web.New(t.Context(), p, memory.NewStore(), opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	s := khttp.NewServer(khttp.Middleware(auth.Server(auth.WithSession(w), auth.WithBearer(p), auth.WithIdentityMapper(mapper))))
	w.Register(s)
	s.Route("/").GET("/who", func(c khttp.Context) error {
		_, err := c.Middleware(func(ctx context.Context, _ any) (any, error) {
			u, ok := auth.UserFromContext(ctx)
			if !ok || u.UserID != "local-external" {
				t.Error("wrong identity", u)
			}
			return nil, nil
		})(c, nil)
		return err
	})
	get := func(path string, cookie *http.Cookie, token bool, code int) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", "https://app.test"+path, nil)
		if cookie != nil {
			r.AddCookie(cookie)
		}
		if token {
			r.Header.Set("Authorization", "Bearer valid")
		}
		out := httptest.NewRecorder()
		s.ServeHTTP(out, r)
		if out.Code != code {
			t.Fatalf("%s: %d %s", path, out.Code, out.Body)
		}
		return out
	}
	binding := get("/auth/login", nil, false, 302).Result().Cookies()[0]
	cookie := get("/auth/callback?code=code&state="+p.state, binding, false, 303).Result().Cookies()[0]
	get("/who", cookie, false, 200)
	get("/who", nil, true, 200)
	get("/who", cookie, true, 400)
}
