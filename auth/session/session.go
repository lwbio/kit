// Package session coordinates browser login and server-side sessions without
// depending on Kratos transports. Cookies are managed by the HTTP adapter.
package session

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/lwbio/kit/auth/provider"
	"golang.org/x/oauth2"
	"golang.org/x/sync/singleflight"
)

var (
	ErrExpired  = errors.New("session: login expired")
	ErrDisabled = errors.New("session: account disabled")
	ErrDenied   = errors.New("session: access denied")
	ErrOrigin   = errors.New("session: invalid origin")
	ErrReturn   = errors.New("session: invalid return path")
)

type config struct {
	Limits
	namespace, origin, login, logout, failure string
	allowed, proxies                          []string
	trusted                                   []netip.Prefix
	local, skip                               bool
	check, stale                              time.Duration
	status                                    provider.UserStatusProvider
	mapper                                    provider.IdentityMapper
}

type Option func(*config)

func WithOrigin(v string) Option { return func(c *config) { c.origin = v } }
func WithAllowedOrigins(v ...string) Option {
	return func(c *config) { c.allowed = append(c.allowed, v...) }
}

func WithTrustedProxies(v ...string) Option {
	return func(c *config) { c.proxies = append(c.proxies, v...) }
}

func WithLocalDevelopment() Option                   { return func(c *config) { c.local = true } }
func WithNamespace(v string) Option                  { return func(c *config) { c.namespace = v } }
func WithLoginRedirect(v string) Option              { return func(c *config) { c.login = v } }
func WithLogoutRedirect(v string) Option             { return func(c *config) { c.logout = v } }
func WithLoginFailureRedirect(v string) Option       { return func(c *config) { c.failure = v } }
func WithIdleTimeout(v time.Duration) Option         { return func(c *config) { c.Idle = v } }
func WithAbsoluteTimeout(v time.Duration) Option     { return func(c *config) { c.Absolute = v } }
func WithRenewalInterval(v time.Duration) Option     { return func(c *config) { c.Renewal = v } }
func WithMaxSessions(n int) Option                   { return func(c *config) { c.MaxSessions = n } }
func WithStatusCheckInterval(v time.Duration) Option { return func(c *config) { c.check = v } }
func WithStatusMaxStaleness(v time.Duration) Option  { return func(c *config) { c.stale = v } }
func WithUserStatusProvider(s provider.UserStatusProvider) Option {
	return func(c *config) { c.status = s }
}

// WithoutUserStatusCheck explicitly disables disabled-account detection by polling.
func WithoutUserStatusCheck() Option                      { return func(c *config) { c.skip = true } }
func WithIdentityMapper(m provider.IdentityMapper) Option { return func(c *config) { c.mapper = m } }

type Manager struct {
	cfg    config
	auth   provider.Authenticator
	store  Backend
	checks singleflight.Group
}

func localHost(h string) bool { return h == "localhost" || net.ParseIP(h).IsLoopback() }
func validURL(raw string, local bool) bool {
	u, e := url.Parse(raw)
	return e == nil && u.Hostname() != "" && u.User == nil && u.Fragment == "" && (u.Scheme == "https" || local && u.Scheme == "http" && localHost(u.Hostname()))
}

func path(raw string) bool {
	u, e := url.Parse(raw)
	return e == nil && strings.HasPrefix(raw, "/") && !strings.HasPrefix(u.Path, "//") && !strings.ContainsAny(u.Path, "\\\r\n") && u.Host == "" && u.Scheme == ""
}

// New opens an isolated store for one application and issuer. Call Close on shutdown.
func New(ctx context.Context, store Store, p provider.Authenticator, opts ...Option) (*Manager, error) {
	c := config{
		Limits: Limits{Idle: 2 * time.Hour, Absolute: 24 * time.Hour, MaxSessions: 5},
		check:  5 * time.Minute, stale: 10 * time.Minute,
		login: "/", logout: "/", mapper: provider.DefaultIdentity,
	}
	for _, o := range opts {
		if o == nil {
			return nil, errors.New("session: nil option")
		}
		o(&c)
	}
	if p == nil || store == nil || p.Issuer() == "" || p.ClientID() == "" || c.mapper == nil {
		return nil, errors.New("session: store, provider and identity mapping required")
	}
	if c.skip && c.status != nil {
		return nil, errors.New("session: conflicting status options")
	}
	if !c.skip && c.status == nil {
		c.status, _ = p.(provider.UserStatusProvider)
		if c.status == nil {
			return nil, errors.New("session: account status provider required")
		}
	}
	if c.Renewal == 0 {
		c.Renewal = min(5*time.Minute, c.Idle/2)
	}
	if c.MaxSessions < 0 || c.Renewal < time.Millisecond || c.Renewal >= c.Idle || c.Idle > c.Absolute || c.check < time.Millisecond || c.stale < c.check {
		return nil, errors.New("session: invalid limits")
	}
	if !path(c.login) || !path(c.logout) || c.failure != "" && !path(c.failure) {
		return nil, ErrReturn
	}
	if c.origin != "" {
		c.allowed = []string{c.origin}
	}
	if len(c.allowed) == 0 && !c.local {
		return nil, ErrOrigin
	}
	for _, v := range c.allowed {
		if !validURL(v, c.local) {
			return nil, ErrOrigin
		}
		u, _ := url.Parse(v)
		if v != u.Scheme+"://"+u.Host || c.local && !localHost(u.Hostname()) {
			return nil, ErrOrigin
		}
	}
	for _, v := range c.proxies {
		prefix, e := netip.ParsePrefix(v)
		if e != nil {
			return nil, ErrOrigin
		}
		c.trusted = append(c.trusted, prefix)
	}
	ns := Hash(p.Issuer() + "\x00" + p.ClientID() + "\x00" + c.namespace)
	backend, err := store.Open(ctx, ns)
	if err != nil {
		return nil, err
	}
	return &Manager{cfg: c, auth: p, store: backend}, nil
}

func (m *Manager) Close()        { m.store.Close() }
func (m *Manager) AppID() string { return m.auth.ClientID() }
func (m *Manager) Local() bool   { return m.cfg.local }
func (m *Manager) MaxAge() int   { return max(1, int(m.cfg.Absolute/time.Second)) }
func (m *Manager) FailureRedirect(reason string) string {
	if m.cfg.failure == "" {
		return ""
	}
	u, _ := url.Parse(m.cfg.failure)
	q := u.Query()
	q.Set("reason", reason)
	u.RawQuery = q.Encode()
	return u.String()
}

// Origin accepts forwarded values only from a configured peer and then checks
// the resulting external origin against the application's exact allowlist.
func (m *Manager) Origin(remote, scheme, host, forwardScheme, forwardHost string) (string, error) {
	if m.cfg.origin != "" {
		return m.cfg.origin, nil
	}
	if ip, err := netip.ParseAddrPort(remote); err == nil {
		for _, p := range m.cfg.trusted {
			if p.Contains(ip.Addr().Unmap()) {
				if forwardScheme != "" {
					scheme = forwardScheme
				}
				if forwardHost != "" {
					host = forwardHost
				}
				break
			}
		}
	}
	return m.checkOrigin(scheme + "://" + host)
}
func (m *Manager) checkOrigin(v string) (string, error) {
	for _, allowed := range m.cfg.allowed {
		if v == allowed {
			return v, nil
		}
	}
	if m.cfg.local && len(m.cfg.allowed) == 0 && validURL(v, true) {
		u, _ := url.Parse(v)
		if localHost(u.Hostname()) && v == u.Scheme+"://"+u.Host {
			return v, nil
		}
	}
	return "", ErrOrigin
}

type LoginRequest struct {
	Origin, ReturnTo, Binding string
	Reauth                    bool
}

type LoginResult struct{ RedirectURL, Binding string }

func (m *Manager) ReturnTo(v string) (string, error) {
	if v == "" {
		return m.cfg.login, nil
	}
	if !path(v) {
		return "", ErrReturn
	}
	return v, nil
}

func (m *Manager) Login(ctx context.Context, r LoginRequest) (LoginResult, error) {
	if _, err := m.checkOrigin(r.Origin); err != nil {
		return LoginResult{}, err
	}
	dest, err := m.ReturnTo(r.ReturnTo)
	if err != nil {
		return LoginResult{}, err
	}
	state := rand.Text()
	if len(r.Binding) != len(state) {
		r.Binding = rand.Text()
	}
	s := LoginState{rand.Text(), oauth2.GenerateVerifier(), r.Origin, dest}
	target, err := m.auth.Authorize(ctx, provider.AuthorizationRequest{
		RedirectURI: r.Origin + "/auth/callback", State: state, Nonce: s.Nonce,
		CodeChallenge: oauth2.S256ChallengeFromVerifier(s.Verifier), Reauth: r.Reauth,
	})
	if err != nil || !validURL(target, m.cfg.local) {
		return LoginResult{}, provider.ErrUnavailable
	}
	err = m.store.SaveLogin(ctx, Hash(r.Binding), Hash(state), s)
	return LoginResult{target, r.Binding}, err
}

type CallbackRequest struct{ Origin, Binding, State, Code, Issuer, Error, Previous string }
type CallbackResult struct{ ID, RedirectURL string }

func (m *Manager) Callback(ctx context.Context, r CallbackRequest) (CallbackResult, error) {
	if r.Binding == "" || r.State == "" {
		return CallbackResult{}, ErrExpired
	}
	s, err := m.store.ConsumeLogin(ctx, Hash(r.Binding), Hash(r.State))
	if err != nil {
		return CallbackResult{}, err
	}
	if s == nil || s.Origin != r.Origin {
		return CallbackResult{}, ErrExpired
	}
	if r.Issuer != "" && r.Issuer != m.auth.Issuer() {
		return CallbackResult{}, provider.ErrInvalid
	}
	if r.Error == "access_denied" {
		return CallbackResult{}, ErrDenied
	}
	if r.Code == "" || r.Error != "" {
		return CallbackResult{}, provider.ErrInvalid
	}
	p, err := m.auth.Authenticate(ctx, provider.AuthenticationRequest{
		RedirectURI: s.Origin + "/auth/callback", Code: r.Code,
		Nonce: s.Nonce, CodeVerifier: s.Verifier,
	})
	if err != nil {
		return CallbackResult{}, err
	}
	if p == nil || p.Issuer != m.auth.Issuer() || p.Subject == "" {
		return CallbackResult{}, provider.ErrInvalid
	}
	id, err := m.cfg.mapper(ctx, *p)
	if err != nil {
		return CallbackResult{}, err
	}
	if strings.TrimSpace(id.UserID) == "" {
		return CallbackResult{}, provider.ErrInvalid
	}
	record := Record{Identity: id, Subject: p.Key(), ProviderSID: p.SessionID}
	if err = m.active(ctx, record, true); err != nil {
		return CallbackResult{}, err
	}
	record.Created = time.Now()
	key := rand.Text()
	if r.Previous != "" {
		r.Previous = Hash(r.Previous)
	}
	if err = m.store.Create(ctx, Hash(key), r.Previous, record, m.cfg.Limits); err != nil {
		return CallbackResult{}, err
	}
	return CallbackResult{key, s.ReturnTo}, nil
}

func (m *Manager) active(ctx context.Context, r Record, force bool) error {
	if m.cfg.skip {
		return nil
	}
	k := Hash(r.Subject.ID + "\x00" + r.Subject.Organization + "\x00" + r.Identity.UserID)
	var cached time.Time
	if !force {
		var err error
		cached, err = m.store.ActiveSince(ctx, k)
		if err != nil {
			return err
		}
		if time.Since(cached) < m.cfg.check {
			return nil
		}
	}
	check := func() (any, error) {
		status, err := m.cfg.status.UserStatus(ctx, r.Subject)
		if err != nil || status == provider.StatusUnknown {
			return nil, provider.ErrUnavailable
		}
		switch status {
		case provider.StatusActive:
			return nil, m.store.MarkActive(ctx, k, m.cfg.stale)
		case provider.StatusDeleted, provider.StatusDisabled:
			if err = m.RevokeUser(ctx, r.Identity.UserID); err != nil {
				return nil, err
			}
			if err = m.store.MarkActive(ctx, k, 0); err != nil {
				return nil, err
			}
			return nil, ErrDisabled
		default:
			return nil, provider.ErrUnavailable
		}
	}
	if force {
		_, err := check()
		return err
	}
	_, err, _ := m.checks.Do(k, check)
	if errors.Is(err, provider.ErrUnavailable) && time.Since(cached) < m.cfg.stale {
		return nil
	}
	return err
}

func (m *Manager) Restore(ctx context.Context, id string) (*Record, error) {
	if id == "" {
		return nil, nil
	}
	r, err := m.store.Restore(ctx, Hash(id), m.cfg.Limits)
	if err != nil || r == nil {
		return nil, err
	}
	if err = m.active(ctx, *r, false); err != nil {
		return nil, err
	}
	return r, nil
}

func (m *Manager) RevokeUser(ctx context.Context, id string) error {
	return m.store.RevokeUser(ctx, id, m.cfg.Absolute)
}

type LogoutResult struct {
	RedirectURL string
	Pending     bool
}

func (m *Manager) Logout(ctx context.Context, id, origin string, r *Record, all, single bool) (LogoutResult, error) {
	out := LogoutResult{RedirectURL: m.cfg.logout}
	if r == nil {
		if all {
			return out, provider.ErrInvalid
		}
		return out, nil
	}
	var err error
	if all {
		err = m.RevokeUser(ctx, r.Identity.UserID)
	} else {
		err = m.store.Revoke(ctx, Hash(id))
	}
	if err != nil {
		return out, err
	}
	if single {
		out.Pending = true
		if p, ok := m.auth.(provider.LogoutProvider); ok {
			target, e := p.LogoutURL(ctx, provider.LogoutRequest{RedirectURI: origin + m.cfg.logout, SessionID: r.ProviderSID, All: all})
			if e == nil && validURL(target, m.cfg.local) {
				out.RedirectURL = target
			}
		}
	}
	return out, nil
}

func (m *Manager) BackchannelLogout(ctx context.Context, token string) error {
	p, ok := m.auth.(provider.LogoutTokenVerifier)
	if !ok || token == "" || len(token) > 64<<10 {
		return provider.ErrInvalid
	}
	e, err := p.VerifyLogoutToken(ctx, token)
	if err != nil || e == nil || e.Issuer != m.auth.Issuer() || e.TokenID == "" || e.Subject == "" && e.SessionID == "" {
		return provider.ErrInvalid
	}
	return m.store.Logout(ctx, *e, m.cfg.Absolute)
}
