package web

import (
	"context"
	"slices"

	"sync"
	"time"

	"github.com/lwbio/kit/auth"
	av1 "github.com/lwbio/kit/auth/api/v1"
	"github.com/lwbio/kit/authz"
	v1 "github.com/lwbio/kit/authz/api/v1"
	"github.com/lwbio/kit/authz/internal/declaration"

	"golang.org/x/sync/singleflight"
)

type cachedPermissions struct {
	codes    []string
	until    time.Time
	snapshot time.Time
}

// GrantedPermissions caches only UI lists. Enforcement always consults the current backend.
func (a *Permissions) GrantedPermissions(ctx context.Context, id string) ([]string, error) {
	if id == "" {
		return nil, unauthorized()
	}

	codes := a.codes
	if len(codes) == 0 {
		return []string{}, nil
	}
	check := a.policy.UserEnforcer()
	if check == nil {
		return nil, unavailable()
	}
	var snapshot time.Time
	if e, ok := check.(interface {
		Ready() bool
		Revision() time.Time
	}); ok {
		if !e.Ready() {
			return nil, unavailable()
		}
		snapshot = e.Revision()
	}
	a.mu.RLock()
	cached, ok := a.cache[id]
	a.mu.RUnlock()
	if ok && cached.snapshot == snapshot && time.Now().Before(cached.until) {
		return slices.Clone(cached.codes), nil
	}
	value, err, _ := a.lookups.Do(snapshot.String()+":"+id, func() (any, error) {
		decisions, err := a.policy.CheckManyForUser(ctx, id, codes)
		if err != nil || len(decisions) != len(codes) {
			return nil, unavailable()
		}
		out := make([]string, 0, len(codes))
		for i, allow := range decisions {
			if allow {
				out = append(out, codes[i])
			}
		}
		if a.cacheTTL > 0 {
			a.mu.Lock()
			if len(a.cache) >= 4096 {
				clear(a.cache)
			}
			a.cache[id] = cachedPermissions{out, time.Now().Add(a.cacheTTL), snapshot}
			a.mu.Unlock()
		}
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	return slices.Clone(value.([]string)), nil
}

type Permissions struct {
	policy   *authz.Policy
	codes    []string
	cacheTTL time.Duration
	mu       sync.RWMutex
	cache    map[string]cachedPermissions
	lookups  singleflight.Group
}

type Option func(*Permissions)

func WithCacheTTL(d time.Duration) Option {
	return func(p *Permissions) {
		if d < 0 {
			panic("authz: negative cache TTL")
		}
		p.cacheTTL = d
	}
}

func WithExtraPermissions(codes ...string) Option {
	return func(p *Permissions) {
		for _, code := range codes {
			if !declaration.Valid(code) {
				panic("authz: invalid permission")
			}
		}
		p.codes = append(p.codes, codes...)
	}
}

func NewPermissions(policy *authz.Policy, opts ...Option) *Permissions {
	if policy == nil {
		panic("authz: nil policy")
	}
	p := &Permissions{policy: policy, cacheTTL: 30 * time.Second, cache: make(map[string]cachedPermissions)}
	for _, o := range opts {
		o(p)
	}
	p.codes = append(p.codes, policy.PermissionCodes()...)
	slices.Sort(p.codes)
	p.codes = slices.Compact(p.codes)
	return p
}

func unauthorized() error { return av1.ErrorUnauthenticated("valid credentials required") }
func unavailable() error  { return v1.ErrorPolicyUnavailable("authorization unavailable") }

type service struct{ a *Permissions }

func Service(p *Permissions) v1.AuthzServiceHTTPServer { return &service{p} }
func (h *service) Permissions(ctx context.Context, _ *v1.PermissionsRequest) (*v1.PermissionsReply, error) {
	user, ok := auth.UserFromContext(ctx)
	if !ok {
		return nil, unauthorized()
	}
	codes, err := h.a.GrantedPermissions(ctx, user.UserID)
	if err != nil {
		return nil, err
	}
	return &v1.PermissionsReply{Permissions: codes}, nil
}
