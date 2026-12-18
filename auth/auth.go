// Package auth authenticates users at the BFF and callers at internal services.
package auth

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/lwbio/kit/auth/provider"
	"github.com/lwbio/kit/auth/session"
	"golang.org/x/sync/singleflight"
	"google.golang.org/protobuf/reflect/protoregistry"
)

type TokenVerifier = provider.TokenVerifier
type ServiceTokenVerifier interface {
	VerifyService(context.Context, string) (Service, error)
}

// SessionResolver adapts an existing login system. Restore must check CSRF
// before returning a cookie-authenticated identity on unsafe methods.
type SessionResolver interface {
	Restore(context.Context, *http.Request) (*session.Record, error)
}

type config struct {
	authenticationOnly bool
	Session            *session.Manager
	resolver           SessionResolver
	web                func(context.Context, IdentityMapper) (*session.Manager, error)
	mapper             IdentityMapper
	actorMapper        ActorMapper
	userVerifier       TokenVerifier
	serviceVerifier    ServiceTokenVerifier
	extra              []string
	cacheTTL           time.Duration
	User               *JWTConfig
	Service            *ServiceConfig
	Policy             policyConfig
	Outbound           ServiceTokenSource
}

// Option configures authentication, authorization or outgoing credentials.
type Option func(*config) error

// WithUserJWT enables BFF authentication with bearer access tokens.
func WithUserJWT(tokens JWTConfig) Option {
	return func(c *config) error {
		if c.User != nil {
			return errors.New("auth: duplicate user JWT configuration")
		}
		c.User = &tokens
		return nil
	}
}

// WithSession enables BFF session authentication, optionally alongside WithUserJWT.
func WithSession(s *session.Manager) Option {
	return func(c *config) error {
		if s == nil || c.Session != nil {
			return errors.New("auth: nil or duplicate session")
		}
		c.Session = s
		return nil
	}
}

// WithWebSession creates a manager owned by Auth. External stores retain ownership of their clients.
func WithWebSession(p provider.Authenticator, store session.Store, opts ...session.Option) Option {
	return func(c *config) error {
		if c.web != nil {
			return errors.New("auth: duplicate web session")
		}
		c.web = func(ctx context.Context, m IdentityMapper) (*session.Manager, error) {
			options := append([]session.Option(nil), opts...)
			if m != nil {
				options = append(options, session.WithIdentityMapper(m))
			}
			return session.New(ctx, store, p, options...)
		}
		return nil
	}
}

// WithSessionResolver enables cookie authentication without the built-in login service.
func WithSessionResolver(r SessionResolver) Option {
	return func(c *config) error {
		if r == nil || c.resolver != nil {
			return errors.New("auth: nil or duplicate session resolver")
		}
		c.resolver = r
		return nil
	}
}

func WithIdentityMapper(m IdentityMapper) Option {
	return func(c *config) error {
		if m == nil || c.mapper != nil {
			return errors.New("auth: nil or duplicate identity mapper")
		}
		c.mapper = m
		return nil
	}
}

func WithActorMapper(m ActorMapper) Option {
	return func(c *config) error {
		if m == nil || c.actorMapper != nil {
			return errors.New("auth: nil or duplicate actor mapper")
		}
		c.actorMapper = m
		return nil
	}
}

func WithUserTokenVerifier(v TokenVerifier) Option {
	return func(c *config) error {
		if v == nil || c.userVerifier != nil {
			return errors.New("auth: nil or duplicate user verifier")
		}
		c.userVerifier = v
		return nil
	}
}

func WithServiceTokenVerifier(v ServiceTokenVerifier) Option {
	return func(c *config) error {
		if v == nil || c.serviceVerifier != nil {
			return errors.New("auth: nil or duplicate service verifier")
		}
		c.serviceVerifier = v
		return nil
	}
}

// WithPermissions adds UI-only codes to the inventory exposed by Permissions.
func WithPermissions(codes ...string) Option {
	return func(c *config) error {
		for _, code := range codes {
			if !permissionCode.MatchString(code) {
				return fmt.Errorf("auth: invalid permission %q", code)
			}
		}
		c.extra = append(c.extra, codes...)
		return nil
	}
}

// WithPermissionCacheTTL controls UI lists only. Zero disables caching.
func WithPermissionCacheTTL(ttl time.Duration) Option {
	return func(c *config) error {
		if ttl < 0 {
			return errors.New("auth: invalid permission cache TTL")
		}
		c.cacheTTL = ttl
		return nil
	}
}

// WithService enables inbound service authentication instead of BFF authentication.
func WithService(service ServiceConfig) Option {
	return func(c *config) error {
		if c.Service != nil {
			return errors.New("auth: duplicate service configuration")
		}
		c.Service = &service
		return nil
	}
}

// WithOutbound enables service calls and can also be used on its own.
func WithOutbound(source ServiceTokenSource) Option {
	return func(c *config) error {
		if source == nil || c.Outbound != nil {
			return errors.New("auth: nil or duplicate outbound token source")
		}
		c.Outbound = source
		return nil
	}
}

// WithServiceAuthenticationOnly verifies inbound services without applying a method policy.
// It cannot be combined with an authorization backend.
func WithServiceAuthenticationOnly() Option {
	return func(c *config) error { c.authenticationOnly = true; return nil }
}

type ServiceConfig struct {
	// IDClaim selects an issuer-controlled application identifier instead of Principals.
	IDClaim string
	// CheckActive runs after local verification on each request or new stream.
	CheckActive func(context.Context, string) error
	JWTConfig
	// Principals maps verified application subjects to logical service IDs.
	Principals map[string]string
	// Require an issuer-controlled string claim unique to machine tokens.
	MachineClaim, MachineValue string
}

type Auth struct {
	authenticationOnly bool
	user               TokenVerifier
	service            *Verifier
	serviceVerifier    ServiceTokenVerifier
	session            *session.Manager
	resolver           SessionResolver
	ownSession         bool
	mapper             IdentityMapper
	actorMapper        ActorMapper
	extra              []string
	cacheTTL           time.Duration
	cache              map[string]cachedPermissions
	lookups            singleflight.Group
	callers            ServiceConfig
	operations         map[string]OperationPolicy
	policy             policyStore
	outbound           ServiceTokenSource
	ctx                context.Context
	cancel             context.CancelFunc
	wg                 sync.WaitGroup
	mu                 sync.RWMutex
	lastErr            error
}

// New validates declarations and loads the first policy before returning.
// The context owns the component's lifetime. Always call Close at shutdown.
func New(ctx context.Context, opts ...Option) (*Auth, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cfg := config{cacheTTL: 30 * time.Second}
	for _, opt := range opts {
		if opt == nil {
			return nil, errors.New("auth: nil option")
		}
		if err := opt(&cfg); err != nil {
			return nil, err
		}
	}
	web := cfg.Session != nil || cfg.web != nil
	if cfg.Session != nil && cfg.web != nil || web && cfg.resolver != nil ||
		cfg.User != nil && cfg.userVerifier != nil ||
		cfg.Service != nil && cfg.serviceVerifier != nil {
		return nil, errors.New("auth: conflicting credential options")
	}
	bff := cfg.User != nil || cfg.userVerifier != nil || web || cfg.resolver != nil
	internal := cfg.Service != nil || cfg.serviceVerifier != nil
	if !bff && len(cfg.extra) > 0 {
		return nil, errors.New("auth: UI permissions require BFF")
	}
	if bff && internal {
		return nil, errors.New("auth: choose one inbound role per component")
	}
	a := &Auth{
		authenticationOnly: cfg.authenticationOnly,
		session:            cfg.Session, resolver: cfg.resolver,
		user: cfg.userVerifier, serviceVerifier: cfg.serviceVerifier,
		outbound: cfg.Outbound, mapper: cfg.mapper, actorMapper: cfg.actorMapper,
		extra: cfg.extra, cacheTTL: cfg.cacheTTL, cache: make(map[string]cachedPermissions),
	}
	if a.mapper == nil {
		a.mapper = provider.DefaultIdentity
	}
	var err error
	if bff {
		a.operations, err = compilePolicies(protoregistry.GlobalFiles, web)
		if err != nil {
			return nil, err
		}
		if cfg.User != nil {
			a.user, err = NewVerifier(*cfg.User)
			if err != nil {
				return nil, err
			}
		}
	} else if cfg.Service != nil {
		s := *cfg.Service
		usingClaim := s.IDClaim != ""
		usingMapping := len(s.Principals) > 0
		if usingClaim == usingMapping || strings.TrimSpace(s.IDClaim) != s.IDClaim || s.IDClaim == s.MachineClaim ||
			strings.TrimSpace(s.MachineClaim) == "" || strings.TrimSpace(s.MachineValue) == "" {
			return nil, errors.New("auth: choose principals or ID claim and supply a distinct machine claim")
		}
		switch s.MachineClaim {
		case "tokenType", "aud", "iss", "sub", "exp", "iat", "nbf":
			return nil, errors.New("auth: expected a distinct machine token claim")
		}
		for sub, id := range s.Principals {
			if strings.TrimSpace(sub) == "" || !ServiceActor(id).Valid() {
				return nil, errors.New("auth: invalid service principal")
			}
		}
		a.service, err = NewVerifier(s.JWTConfig)
		if err != nil {
			return nil, err
		}
		s.Principals = maps.Clone(s.Principals)
		a.callers = s
	} else if !internal && cfg.Outbound == nil {
		return nil, errors.New("auth: missing user, service or outbound configuration")
	}

	p := cfg.Policy
	if cfg.authenticationOnly && (!internal || p.Source != nil || p.Enforce != nil) {
		return nil, errors.New("auth: service authentication only requires inbound service credentials and no policy")
	}
	needPolicy := internal && !cfg.authenticationOnly || len(a.Permissions()) > 0
	if p.Source != nil && p.Enforce != nil {
		return nil, errors.New("auth: choose local policy or remote authorization")
	}
	if needPolicy && p.Source == nil && p.Enforce == nil {
		return nil, errors.New("auth: protected operations require a policy backend")
	}
	if p.Source == nil && (p.RefreshInterval != 0 || p.RefreshTimeout != 0 || p.MaxStaleness != 0) {
		return nil, errors.New("auth: policy refresh settings require WithPolicySource")
	}
	if p.RefreshInterval == 0 {
		p.RefreshInterval = time.Minute
	}
	if p.RefreshTimeout == 0 {
		p.RefreshTimeout = 5 * time.Second
	}
	if p.MaxStaleness == 0 {
		p.MaxStaleness = 10 * time.Minute
	}
	if p.RefreshInterval < 0 || p.RefreshTimeout < 0 || p.MaxStaleness <= p.RefreshInterval {
		return nil, errors.New("auth: invalid policy refresh settings")
	}
	if v, ok := p.Enforce.(interface{ Validate() error }); ok {
		if err := v.Validate(); err != nil {
			return nil, fmt.Errorf("auth: invalid authorizer: %w", err)
		}
	}
	a.policy.cfg = p
	if cfg.web != nil {
		a.session, err = cfg.web(ctx, cfg.mapper)
		if err != nil {
			return nil, err
		}
		a.ownSession = true
	}
	if p.Source != nil {
		if err = a.policy.load(ctx, bff); err != nil {
			if a.ownSession {
				a.session.Close()
			}
			return nil, fmt.Errorf("auth: initial policy: %w", err)
		}
	}
	a.ctx, a.cancel = context.WithCancel(ctx)
	if p.Source != nil {
		a.wg.Go(func() {
			ticker := time.NewTicker(p.RefreshInterval)
			defer ticker.Stop()
			for {
				select {
				case <-a.ctx.Done():
					return
				case <-ticker.C:
					err := a.policy.load(a.ctx, bff)
					a.mu.Lock()
					a.lastErr = err
					if err == nil {
						clear(a.cache)
					}
					a.mu.Unlock()
				}
			}
		})
	}
	return a, nil
}

func (a *Auth) Close() {
	a.cancel()
	a.wg.Wait()
	if a.ownSession {
		a.session.Close()
	}
}

func (a *Auth) LastError() error { a.mu.RLock(); defer a.mu.RUnlock(); return a.lastErr }
func (a *Auth) Ready() bool {
	if a.ctx.Err() != nil {
		return false
	}
	if a.policy.cfg.Source == nil {
		return true
	}
	_, err := a.policy.decision()
	return err == nil
}
