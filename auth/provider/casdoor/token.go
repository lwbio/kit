package casdoor

import (
	"context"
	"encoding/json"

	"io"
	"net"
	"net/http"
	"net/url"
	"strings"

	"github.com/lwbio/kit/auth/provider"
)

// TokenClient exchanges and revokes tokens for a Casdoor application.
type TokenClient struct{ api api }
type Tokens struct {
	AccessToken  string
	RefreshToken string
	ExpiresIn    int32
}

func NewTokenClient(endpoint, id, secret string, opts ...Option) (*TokenClient, error) {
	cfg := &Provider{}
	for _, o := range opts {
		if o == nil {
			return nil, provider.ErrInvalid
		}
		o(cfg)
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || strings.TrimSpace(id) == "" || strings.TrimSpace(secret) == "" {
		return nil, provider.ErrInvalid
	}
	local := u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()
	if u.Scheme != "https" && !(cfg.local && local && u.Scheme == "http") {
		return nil, provider.ErrInvalid
	}
	return &TokenClient{api{strings.TrimSuffix(endpoint, "/"), id, secret}}, nil
}

func (c *TokenClient) RefreshToken(ctx context.Context, refresh string) (Tokens, error) {
	if refresh == "" {
		return Tokens{}, provider.ErrInvalid
	}
	return c.exchange(ctx, "access_token", url.Values{"grant_type": {"refresh_token"}, "refresh_token": {refresh}})
}
func (c *TokenClient) RevokeToken(ctx context.Context, refresh string) error {
	if refresh == "" {
		return provider.ErrInvalid
	}
	_, err := c.exchange(ctx, "revoke", url.Values{"token_type_hint": {"refresh_token"}, "token": {refresh}})
	return err
}

func (c *TokenClient) exchange(ctx context.Context, action string, form url.Values) (Tokens, error) {
	form.Set("client_id", c.api.id)
	form.Set("client_secret", c.api.secret)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.api.endpoint+"/api/login/oauth/"+action, strings.NewReader(form.Encode()))
	if err != nil {
		return Tokens{}, provider.ErrUnavailable
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := client.Do(req)
	if err != nil {
		return Tokens{}, provider.ErrUnavailable
	}
	defer resp.Body.Close()
	const limit = 1 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(raw) > limit || resp.StatusCode >= 500 {
		return Tokens{}, provider.ErrUnavailable
	}
	if action == "revoke" && resp.StatusCode == http.StatusOK && len(raw) == 0 {
		return Tokens{}, nil
	}
	var result struct {
		Access  string `json:"access_token"`
		Refresh string `json:"refresh_token"`
		Expires int32  `json:"expires_in"`
		Error   string `json:"error"`
		Status  string `json:"status"`
	}
	if json.Unmarshal(raw, &result) != nil {
		return Tokens{}, provider.ErrUnavailable
	}
	switch result.Error {

	case "invalid_grant", "invalid_token":
		return Tokens{}, provider.ErrInvalid
	case "":
	default:
		return Tokens{}, provider.ErrUnavailable
	}
	if resp.StatusCode != http.StatusOK || result.Status == "error" {
		return Tokens{}, provider.ErrUnavailable
	}
	if action == "revoke" {
		if result.Status == "ok" {
			return Tokens{}, nil
		}
		return Tokens{}, provider.ErrUnavailable
	}
	t := Tokens{result.Access, result.Refresh, result.Expires}
	if t.AccessToken == "" || (t.RefreshToken == "" && form.Get("grant_type") != "urn:ietf:params:oauth:grant-type:token-exchange") || t.ExpiresIn <= 0 {
		return Tokens{}, provider.ErrUnavailable
	}
	return t, nil
}
