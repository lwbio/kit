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
)

// NewIntrospector checks a locally verified access token against Casdoor.
// The endpoint and resource server credentials must be trusted configuration.
func NewIntrospector(endpoint, id, secret string) (func(context.Context, string) error, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" || strings.TrimSpace(id) == "" || secret == "" {
		return nil, errors.New("casdoor: HTTPS introspection endpoint and client credentials required")
	}
	return introspector(&http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, endpoint, id, secret), nil
}

func introspector(client *http.Client, endpoint, id, secret string) func(context.Context, string) error {
	return func(ctx context.Context, token string) error {
		form := url.Values{"token": {token}, "token_type_hint": {"access_token"}}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
		if err != nil {
			return provider.ErrUnavailable
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.SetBasicAuth(id, secret)
		res, err := client.Do(req)
		if err != nil {
			return provider.ErrUnavailable
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			return provider.ErrUnavailable
		}
		data, err := io.ReadAll(io.LimitReader(res.Body, 65537))
		var result struct {
			Active *bool `json:"active"`
		}
		if err != nil || len(data) > 65536 || json.Unmarshal(data, &result) != nil || result.Active == nil {
			return provider.ErrUnavailable
		}
		if !*result.Active {
			return provider.ErrInvalid
		}
		return nil
	}
}
