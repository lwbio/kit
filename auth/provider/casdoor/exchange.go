package casdoor

import (
	"context"
	"crypto/sha256"
	"github.com/lwbio/kit/auth/provider"
	"golang.org/x/sync/singleflight"
	"net/url"
	"sync"
	"time"
)

// Delegator accepts only explicitly configured service destinations.
type Delegator struct {
	Client  *TokenClient
	Targets map[string]string
	mu      sync.Mutex
	cache   map[[32]byte]delegatedToken
	group   singleflight.Group
}
type delegatedToken struct {
	value string
	until time.Time
}

func (d *Delegator) Delegate(ctx context.Context, service, subject, actor string) (string, error) {
	target := d.Targets[service]
	if target == "" || subject == "" || actor == "" || d.Client == nil {
		return "", provider.ErrInvalid
	}
	key := sha256.Sum256([]byte(subject + "\x00" + actor + "\x00" + target))
	v, err, _ := d.group.Do(string(key[:]), func() (any, error) {
		d.mu.Lock()
		item := d.cache[key]
		d.mu.Unlock()
		now := time.Now()
		if now.Before(item.until) {
			return item.value, nil
		}
		const access = "urn:ietf:params:oauth:token-type:access_token"
		t, e := d.Client.exchange(ctx, "access_token", url.Values{"grant_type": {"urn:ietf:params:oauth:grant-type:token-exchange"}, "subject_token": {subject}, "subject_token_type": {access}, "actor_token": {actor}, "actor_token_type": {access}, "audience": {target}, "expires_in": {"60"}})
		if e != nil {
			return "", e
		}
		if t.ExpiresIn > 60 {
			return "", provider.ErrInvalid
		}
		if t.ExpiresIn > 10 {
			d.mu.Lock()
			if d.cache == nil {
				d.cache = make(map[[32]byte]delegatedToken)
			}
			if len(d.cache) >= 4096 {
				for k, v := range d.cache {
					if !now.Before(v.until) {
						delete(d.cache, k)
					}
				}
			}
			if len(d.cache) < 4096 {
				d.cache[key] = delegatedToken{t.AccessToken, now.Add(time.Duration(t.ExpiresIn-10) * time.Second)}
			}
			d.mu.Unlock()
		}
		return t.AccessToken, nil
	})
	if err != nil {
		return "", err
	}
	return v.(string), nil
}
