package auth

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
	"google.golang.org/grpc/credentials"
)

type ServiceTokenSource interface {
	Token(context.Context, string) (string, error)
}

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
	mu    sync.Mutex
	token *oauth2.Token
	retry time.Time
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
	if entry.token.Valid() {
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
	entry.token = token
	return token.AccessToken, nil
}

type serviceCredentials struct {
	a        *Auth
	audience string
}

func (c serviceCredentials) RequireTransportSecurity() bool { return true }
func (c serviceCredentials) GetRequestMetadata(ctx context.Context, _ ...string) (map[string]string, error) {
	if c.a.ctx.Err() != nil {
		return nil, errors.New("auth: closed")
	}
	token, err := c.a.outbound.Token(ctx, c.audience)
	if err != nil || token == "" || strings.ContainsAny(token, " \t\n\r") {
		return nil, errors.New("auth: service credentials unavailable")
	}
	return map[string]string{"authorization": "Bearer " + token}, nil
}

// Credentials acquires a fresh service credential when the RPC is sent.
func (a *Auth) Credentials(audience string) (credentials.PerRPCCredentials, error) {
	if a == nil || a.outbound == nil || strings.TrimSpace(audience) == "" {
		return nil, errors.New("auth: outbound token source and service audience required")
	}
	return serviceCredentials{a, audience}, nil
}

func (a *Auth) ActorMetadata(ctx context.Context) string {
	actor, _ := ActorFromContext(ctx)
	return actor.Encode()
}
