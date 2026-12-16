// Package oidc implements authorization code login with PKCE.
package oidc

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	core "github.com/coreos/go-oidc/v3/oidc"
	"github.com/lwbio/kit/auth/provider"
	"golang.org/x/oauth2"
)

type Provider struct {
	issuer   string
	oauth    oauth2.Config
	verifier *core.IDTokenVerifier
	logout   string
	local    bool
}

type Option func(*Provider)

func WithLocalDevelopment() Option   { return func(p *Provider) { p.local = true } }
func (p *Provider) Issuer() string   { return p.issuer }
func (p *Provider) ClientID() string { return p.oauth.ClientID }
func (p *Provider) valid(raw string) bool {
	u, e := url.Parse(raw)
	if e != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return false
	}
	return u.Scheme == "https" || p.local && u.Scheme == "http" && (u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback())
}

func New(ctx context.Context, issuer, clientID, secret string, opts ...Option) (*Provider, error) {
	p := &Provider{issuer: issuer}
	for _, o := range opts {
		if o == nil {
			return nil, errors.New("oidc: nil option")
		}
		o(p)
	}
	if !p.valid(issuer) || strings.ContainsAny(issuer, "?#") || clientID == "" || secret == "" {
		return nil, errors.New("oidc: invalid issuer or credentials")
	}
	discovery, err := core.NewProvider(httpContext(ctx), issuer)
	if err != nil {
		return nil, err
	}
	var meta struct {
		Keys   string `json:"jwks_uri"`
		Logout string `json:"end_session_endpoint"`
	}
	ep := discovery.Endpoint()
	if discovery.Claims(&meta) != nil || !p.valid(meta.Keys) || !p.valid(ep.AuthURL) || !p.valid(ep.TokenURL) || meta.Logout != "" && !p.valid(meta.Logout) {
		return nil, errors.New("oidc: invalid discovery endpoints")
	}
	p.logout = meta.Logout
	p.oauth = oauth2.Config{ClientID: clientID, ClientSecret: secret, Endpoint: ep, Scopes: []string{core.ScopeOpenID, "profile"}}
	p.verifier = discovery.Verifier(&core.Config{ClientID: clientID})
	return p, nil
}

func httpContext(ctx context.Context) context.Context {
	c := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if custom, ok := ctx.Value(oauth2.HTTPClient).(*http.Client); ok {
		c.Transport = custom.Transport
	}
	return core.ClientContext(ctx, c)
}

func (p *Provider) Authorize(_ context.Context, r provider.AuthorizationRequest) (string, error) {
	cfg := p.oauth
	cfg.RedirectURL = r.RedirectURI
	opts := []oauth2.AuthCodeOption{core.Nonce(r.Nonce), oauth2.SetAuthURLParam("code_challenge_method", "S256"), oauth2.SetAuthURLParam("code_challenge", r.CodeChallenge)}
	if r.Reauth {
		opts = append(opts, oauth2.SetAuthURLParam("prompt", "login"))
	}
	return cfg.AuthCodeURL(r.State, opts...), nil
}

func (p *Provider) Authenticate(ctx context.Context, r provider.AuthenticationRequest) (*provider.Principal, error) {
	cfg := p.oauth
	cfg.RedirectURL = r.RedirectURI
	token, err := cfg.Exchange(httpContext(ctx), r.Code, oauth2.VerifierOption(r.CodeVerifier))
	if err != nil {
		var re *oauth2.RetrieveError
		if errors.As(err, &re) && re.ErrorCode == "invalid_grant" {
			return nil, provider.ErrInvalid
		}
		return nil, provider.ErrUnavailable
	}
	raw, _ := token.Extra("id_token").(string)
	id, err := p.verifier.Verify(ctx, raw)
	if err != nil || id.Nonce != r.Nonce || r.Nonce == "" || id.Subject == "" || id.AccessTokenHash != "" && id.VerifyAccessToken(token.AccessToken) != nil {
		return nil, provider.ErrInvalid
	}
	var claims map[string]any
	if id.Claims(&claims) != nil {
		return nil, provider.ErrInvalid
	}
	sid, _ := claims["sid"].(string)
	return &provider.Principal{Issuer: id.Issuer, Subject: id.Subject, SessionID: sid, Claims: claims}, nil
}

func (p *Provider) LogoutURL(_ context.Context, r provider.LogoutRequest) (string, error) {
	if p.logout == "" {
		return "", provider.ErrUnavailable
	}
	u, _ := url.Parse(p.logout)
	q := u.Query()
	q.Set("client_id", p.ClientID())
	q.Set("post_logout_redirect_uri", r.RedirectURI)
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func (p *Provider) VerifyLogoutToken(ctx context.Context, raw string) (*provider.LogoutEvent, error) {
	id, err := p.verifier.Verify(ctx, raw)
	if err != nil || id.IssuedAt.IsZero() || id.IssuedAt.After(time.Now().Add(time.Minute)) || time.Since(id.IssuedAt) > 5*time.Minute {
		return nil, provider.ErrInvalid
	}
	var c struct {
		SID    string                    `json:"sid"`
		JTI    string                    `json:"jti"`
		Nonce  json.RawMessage           `json:"nonce"`
		Events map[string]map[string]any `json:"events"`
	}
	if id.Claims(&c) != nil || c.Nonce != nil || c.JTI == "" || id.Subject == "" && c.SID == "" || c.Events["http://schemas.openid.net/event/backchannel-logout"] == nil {
		return nil, provider.ErrInvalid
	}
	return &provider.LogoutEvent{Issuer: id.Issuer, Subject: id.Subject, SessionID: c.SID, TokenID: c.JTI}, nil
}
