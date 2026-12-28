package jwt

import (
	"context"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/lwbio/kit/auth/provider"
)

type JWTConfig struct {
	Issuer   string
	Audience string
	Shared   bool
	JWKSURL  string
}

var (
	errInvalid = provider.ErrInvalid
	errJWKS    = errors.New("auth: JWKS unavailable")
)

type Verifier struct {
	shared      bool
	maxLifetime time.Duration
	expected    jwt.Expected
	endpoint    string
	client      *http.Client

	mu            sync.RWMutex
	keys          map[string]*rsa.PublicKey
	expires       time.Time
	retryAfter    time.Time
	refreshFailed bool
	refresh       sync.Mutex
}

func NewVerifier(cfg JWTConfig) (*Verifier, error) {
	if strings.TrimSpace(cfg.Issuer) == "" || strings.TrimSpace(cfg.Audience) == "" {
		return nil, errors.New("auth: issuer and audience are required")
	}
	u, err := url.Parse(cfg.JWKSURL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return nil, errors.New("auth: invalid JWKS URL")
	}
	local := u.Hostname() == "localhost" || u.Hostname() == "127.0.0.1" || u.Hostname() == "::1"
	if u.Scheme != "https" && !(local && u.Scheme == "http") {
		return nil, errors.New("auth: JWKS URL requires HTTPS except on loopback")
	}
	return &Verifier{
		shared: cfg.Shared, expected: jwt.Expected{Issuer: cfg.Issuer, AnyAudience: jwt.Audience{cfg.Audience}},
		endpoint: cfg.JWKSURL,
		client: &http.Client{
			Timeout:       5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// Verify validates signature, issuer, target audience and lifetime. Use a
// dedicated API audience distinct from all ID token and machine audiences.
func (v *Verifier) Verify(ctx context.Context, raw string) (*provider.Principal, error) {
	extra := make(map[string]any)
	if len(raw) > 16384 || strings.ContainsAny(raw, " \r\n\t") {
		return nil, errInvalid
	}
	token, err := jwt.ParseSigned(raw, []jose.SignatureAlgorithm{jose.RS256})
	if err != nil || len(token.Headers) != 1 || token.Headers[0].KeyID == "" {
		return nil, errInvalid
	}
	key, err := v.key(ctx, token.Headers[0].KeyID)
	if err != nil {
		return nil, err
	}
	var claims jwt.Claims
	if token.Claims(key, &claims, &extra) != nil || claims.Expiry == nil || strings.TrimSpace(claims.Subject) == "" {
		return nil, errInvalid
	}
	if v.maxLifetime > 0 {
		if claims.IssuedAt == nil || !claims.Expiry.Time().After(claims.IssuedAt.Time()) || claims.Expiry.Time().Sub(claims.IssuedAt.Time()) > v.maxLifetime {
			return nil, errInvalid
		}
	}
	org, _ := extra["owner"].(string)
	expected := v.expected
	if v.shared {
		if org == "" || extra["azp"] != expected.AnyAudience[0] || extra["tokenType"] != "access-token" || extra["type"] == "application" {
			return nil, errInvalid
		}
		expected.AnyAudience = jwt.Audience{expected.AnyAudience[0] + "-org-" + org}
	}
	if claims.ValidateWithLeeway(expected, 0) != nil {
		return nil, errInvalid
	}
	if typ, ok := extra["tokenType"]; ok && typ != "access-token" {
		return nil, errInvalid
	}
	return &provider.Principal{Organization: org, Subject: claims.Subject, Issuer: claims.Issuer, Claims: extra}, nil
}

func (v *Verifier) cached(kid string) (*rsa.PublicKey, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	now := time.Now()
	if key := v.keys[kid]; key != nil && now.Before(v.expires) {
		return key, nil
	}
	if now.Before(v.retryAfter) {
		if v.refreshFailed {
			return nil, errJWKS
		}
		return nil, errInvalid
	}
	return nil, nil
}

func (v *Verifier) key(ctx context.Context, kid string) (*rsa.PublicKey, error) {
	if key, err := v.cached(kid); key != nil || err != nil {
		return key, err
	}
	// Serialize refreshes without blocking readers of unexpired keys.
	v.refresh.Lock()
	defer v.refresh.Unlock()
	if key, err := v.cached(kid); key != nil || err != nil {
		return key, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	keys, err := v.fetch(ctx)
	v.mu.Lock()
	defer v.mu.Unlock()
	v.refreshFailed = err != nil
	if err != nil {
		if ctx.Err() == nil {
			v.retryAfter = time.Now().Add(5 * time.Second)
		}
		return nil, fmt.Errorf("%w: %w", errJWKS, err)
	}
	// Allow immediate rotation after a successful cold start, then limit
	// unknown key IDs to one extra fetch per 30 seconds.
	if v.keys != nil || keys[kid] == nil {
		v.retryAfter = time.Now().Add(30 * time.Second)
	}
	v.keys = keys
	v.expires = time.Now().Add(5 * time.Minute)
	if keys[kid] == nil {
		return nil, errInvalid
	}
	return keys[kid], nil
}

func (v *Verifier) fetch(ctx context.Context) (map[string]*rsa.PublicKey, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, v.endpoint, nil)
	if err != nil {
		return nil, err
	}
	resp, err := v.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	const limit = 1 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if len(data) > limit {
		return nil, errors.New("JWKS too large")
	}
	var set jose.JSONWebKeySet
	if err := json.Unmarshal(data, &set); err != nil {
		return nil, err
	}
	keys := make(map[string]*rsa.PublicKey)
	for _, jwk := range set.Keys {
		pub, ok := jwk.Key.(*rsa.PublicKey)
		if !ok || pub.N.BitLen() < 2048 || jwk.KeyID == "" || (jwk.Use != "" && jwk.Use != "sig") || (jwk.Algorithm != "" && jwk.Algorithm != "RS256") {
			continue
		}
		if keys[jwk.KeyID] != nil {
			return nil, errors.New("duplicate signing key ID")
		}
		keys[jwk.KeyID] = pub
	}
	if len(keys) == 0 {
		return nil, errors.New("no suitable signing keys")
	}
	return keys, nil
}
