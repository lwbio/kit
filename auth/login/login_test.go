package login_test

import (
	"context"
	"errors"
	"testing"

	"github.com/lwbio/kit/auth/login"
	"github.com/lwbio/kit/auth/provider"
	"github.com/lwbio/kit/auth/store/memory"
	"golang.org/x/oauth2"
)

type issuer struct{ start provider.AuthorizationRequest }

func (*issuer) Issuer() string   { return "https://issuer.test" }
func (*issuer) ClientID() string { return "app" }
func (p *issuer) Authorize(_ context.Context, r provider.AuthorizationRequest) (string, error) {
	p.start = r
	return p.Issuer() + "/login", nil
}

func (p *issuer) Authenticate(_ context.Context, r provider.AuthenticationRequest) (*provider.Principal, error) {
	if r.Code != "code" || r.Nonce == "" || r.Nonce != p.start.Nonce || r.RedirectURI != p.start.RedirectURI || oauth2.S256ChallengeFromVerifier(r.CodeVerifier) != p.start.CodeChallenge {
		return nil, provider.ErrInvalid
	}
	return &provider.Principal{Subject: "alice", Issuer: p.Issuer(), SessionID: "sid"}, nil
}

func TestCallbackConsumesState(t *testing.T) {
	ctx := t.Context()
	p := new(issuer)
	f, err := login.New(ctx, p, memory.NewStore())
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	const origin = "https://app.test"
	if _, err = f.Login(ctx, login.LoginRequest{Origin: origin, ReturnTo: "//outside.test/"}); !errors.Is(err, login.ErrReturn) {
		t.Fatal(err)
	}
	start, err := f.Login(ctx, login.LoginRequest{Origin: origin, ReturnTo: "/orders"})
	if err != nil {
		t.Fatal(err)
	}
	req := login.CallbackRequest{Code: "code", Origin: origin, Binding: start.Binding, State: p.start.State}
	got, err := f.Callback(ctx, req)
	if err != nil || got.Identity.UserID != "alice" || got.RedirectURL != "/orders" || got.ProviderSID != "sid" {
		t.Fatal(got, err)
	}
	if _, err = f.Callback(ctx, req); !errors.Is(err, login.ErrExpired) {
		t.Fatal("callback replay", err)
	}
}
