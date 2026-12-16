// Package casdoor adds organization checks and the Casdoor public APIs to OIDC.
package casdoor

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/lwbio/kit/auth/provider"
	"github.com/lwbio/kit/auth/provider/oidc"
)

type Provider struct {
	*oidc.Provider
	api          api
	organization string
	local        bool
}

type Option func(*Provider)

func WithOrganization(name string) Option { return func(p *Provider) { p.organization = name } }
func WithLocalDevelopment() Option        { return func(p *Provider) { p.local = true } }

func New(ctx context.Context, issuer, id, secret string, opts ...Option) (*Provider, error) {
	p := &Provider{}
	for _, o := range opts {
		if o == nil {
			return nil, errors.New("casdoor: nil option")
		}
		o(p)
	}
	var options []oidc.Option
	if p.local {
		options = append(options, oidc.WithLocalDevelopment())
	}
	base, err := oidc.New(ctx, issuer, id, secret, options...)
	if err != nil {
		return nil, err
	}
	p.Provider = base
	p.api = api{strings.TrimSuffix(issuer, "/"), id, secret}
	return p, nil
}

func (p *Provider) Authenticate(ctx context.Context, r provider.AuthenticationRequest) (*provider.Principal, error) {
	user, err := p.Provider.Authenticate(ctx, r)
	if err != nil {
		return nil, err
	}
	if typ, ok := user.Claims["tokenType"]; ok && typ != "id-token" {
		return nil, provider.ErrInvalid
	}
	org, _ := user.Claims["owner"].(string)
	if org == "" {
		org = p.organization
	}
	if org == "" || p.organization != "" && org != p.organization {
		return nil, provider.ErrInvalid
	}
	user.Organization = org
	return user, nil
}

type api struct{ endpoint, id, secret string }

var client = &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func (a api) call(ctx context.Context, method, path string, q url.Values, body io.Reader, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, a.endpoint+path+"?"+q.Encode(), body)
	if err != nil {
		return provider.ErrUnavailable
	}
	req.SetBasicAuth(a.id, a.secret)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		return provider.ErrUnavailable
	}
	defer resp.Body.Close()
	const maxBytes = 1 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	var result struct {
		Status string
		Data   json.RawMessage
	}
	if err != nil || resp.StatusCode != http.StatusOK || len(data) > maxBytes || json.Unmarshal(data, &result) != nil || result.Status != "ok" || json.Unmarshal(result.Data, out) != nil {
		return provider.ErrUnavailable
	}
	return nil
}

func (p *Provider) UserStatus(ctx context.Context, s provider.Subject) (provider.UserStatus, error) {
	if s.Issuer != p.Issuer() || s.ID == "" || s.Organization == "" || p.organization != "" && s.Organization != p.organization {
		return provider.StatusUnknown, provider.ErrInvalid
	}
	var user *struct {
		ID, Owner   string
		IsForbidden *bool
		IsDeleted   bool
	}
	err := p.api.call(ctx, http.MethodGet, "/api/get-user", url.Values{"owner": {s.Organization}, "userId": {s.ID}}, nil, &user)
	if err != nil {
		return provider.StatusUnknown, err
	}
	if user == nil {
		return provider.StatusDeleted, nil
	}
	if user.ID != s.ID || user.Owner != s.Organization {
		return provider.StatusUnknown, provider.ErrInvalid
	}
	if user.IsDeleted {
		return provider.StatusDeleted, nil
	}
	if user.IsForbidden == nil {
		return provider.StatusUnknown, provider.ErrUnavailable
	}
	if *user.IsForbidden {
		return provider.StatusDisabled, nil
	}
	return provider.StatusActive, nil
}
