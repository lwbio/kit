package oauth2

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
)

// ClientCredentials caches short-lived OAuth2 client credentials per resource.
// Configure one instance per calling application before sharing it.
type ClientCredentials struct {
	TokenURL, ClientID, ClientSecret string
	// Resources maps service discovery names to OAuth resource URIs.
	// When set, only explicitly mapped destinations may request tokens.
	Resources map[string]string
	cache     sync.Map
}

type tokenEntry struct {
	mu        sync.Mutex
	token     *oauth2.Token
	retry     time.Time
	refreshAt time.Time
}

func (s *ClientCredentials) Token(ctx context.Context, service string) (string, error) {
	endpoint, err := url.Parse(s.TokenURL)
	if err != nil || endpoint.Scheme != "https" || endpoint.Hostname() == "" || endpoint.User != nil || s.ClientID == "" || s.ClientSecret == "" || service == "" {
		return "", errors.New("auth: invalid service token configuration")
	}
	audience := service
	if s.Resources != nil {
		audience = s.Resources[service]
		resource, err := url.Parse(audience)
		if err != nil || !resource.IsAbs() || resource.User != nil || strings.ContainsAny(audience, "# \t\r\n") {
			return "", errors.New("auth: missing or invalid service resource URI")
		}
	}
	v, _ := s.cache.LoadOrStore(audience, &tokenEntry{})
	entry := v.(*tokenEntry)
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if entry.token.Valid() && (entry.refreshAt.IsZero() || time.Now().Before(entry.refreshAt)) {
		return entry.token.AccessToken, nil
	}
	if time.Now().Before(entry.retry) {
		return "", errors.New("auth: service token temporarily unavailable")
	}
	cfg := clientcredentials.Config{TokenURL: s.TokenURL, ClientID: s.ClientID, ClientSecret: s.ClientSecret,
		EndpointParams: url.Values{"resource": {audience}}, AuthStyle: oauth2.AuthStyleInHeader}
	client := &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	token, err := cfg.Token(context.WithValue(ctx, oauth2.HTTPClient, client))
	if err != nil || !token.Valid() || token.Expiry.IsZero() || !strings.EqualFold(token.Type(), "Bearer") {
		if ctx.Err() == nil {
			entry.retry = time.Now().Add(time.Second)
		}
		return "", errors.New("auth: could not obtain a valid service token")
	}
	// Refresh on demand 30s early for normal machine tokens. Avoid
	// defeating reuse of unusually short tokens.
	entry.refreshAt = time.Time{}
	if time.Until(token.Expiry) > 30*time.Second {
		entry.refreshAt = token.Expiry.Add(-30 * time.Second)
	}
	entry.token = token
	return token.AccessToken, nil
}
