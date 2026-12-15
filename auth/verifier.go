package auth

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
)

type Config struct {
	Issuer   string
	Audience string
	JWKSURL  string
}

var (
	errInvalid = errors.New("auth: invalid token")
	errJWKS    = errors.New("auth: JWKS unavailable")
)

type Verifier struct {
	expected jwt.Expected
	endpoint string
	client   *http.Client

	mu            sync.RWMutex
	keys          map[string]*rsa.PublicKey
	expires       time.Time
	retryAfter    time.Time
	refreshFailed bool
	refresh       sync.Mutex
}

func NewVerifier(cfg Config) (*Verifier, error) {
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
		expected: jwt.Expected{Issuer: cfg.Issuer, AnyAudience: jwt.Audience{cfg.Audience}},
		endpoint: cfg.JWKSURL,
		client: &http.Client{
			Timeout:       5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// Verify validates a compact RS256 JWT and uses its subject as the user ID.
func (v *Verifier) Verify(ctx context.Context, raw string) (Identity, error) {
	if len(raw) > 16384 || strings.ContainsAny(raw, " \r\n\t") {
		return Identity{}, errInvalid
	}
	token, err := jwt.ParseSigned(raw, []jose.SignatureAlgorithm{jose.RS256})
	if err != nil || len(token.Headers) != 1 || token.Headers[0].KeyID == "" {
		return Identity{}, errInvalid
	}
	key, err := v.key(ctx, token.Headers[0].KeyID)
	if err != nil {
		return Identity{}, err
	}
	var claims jwt.Claims
	if token.Claims(key, &claims) != nil || claims.Expiry == nil || strings.TrimSpace(claims.Subject) == "" {
		return Identity{}, errInvalid
	}
	if claims.ValidateWithLeeway(v.expected, 0) != nil {
		return Identity{}, errInvalid
	}
	return Identity{UserID: claims.Subject}, nil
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
