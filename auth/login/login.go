package login

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"net/url"
	"strings"

	"github.com/lwbio/kit/auth/provider"
	"golang.org/x/oauth2"
)

var (
	ErrExpired = errors.New("login: login expired")
	ErrDenied  = errors.New("login: access denied")
	ErrOrigin  = errors.New("login: invalid origin")
	ErrReturn  = errors.New("login: invalid return path")
)

type config struct {
	conflict                    bool
	login, logout, failure, app string
	local                       bool
	mapper                      provider.IdentityMapper
}

type Option func(*config)

func WithAppID(v string) Option {
	return func(c *config) {
		if c.app != "" && c.app != v {
			c.conflict = true
		}
		c.app = v
	}
}
func WithLocalDevelopment() Option                        { return func(c *config) { c.local = true } }
func WithLoginRedirect(v string) Option                   { return func(c *config) { c.login = v } }
func WithLogoutRedirect(v string) Option                  { return func(c *config) { c.logout = v } }
func WithLoginFailureRedirect(v string) Option            { return func(c *config) { c.failure = v } }
func WithIdentityMapper(m provider.IdentityMapper) Option { return func(c *config) { c.mapper = m } }

type Flow struct {
	cfg   config
	auth  provider.Authenticator
	store Backend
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

func New(ctx context.Context, p provider.Authenticator, store Store, opts ...Option) (*Flow, error) {
	c := config{
		login: "/", logout: "/", mapper: provider.DefaultIdentity,
	}
	for _, o := range opts {
		if o == nil {
			return nil, errors.New("login: nil option")
		}
		o(&c)
		if c.conflict {
			return nil, errors.New("login: conflicting configuration")
		}
	}
	if p == nil || store == nil || p.Issuer() == "" || p.ClientID() == "" || c.mapper == nil {
		return nil, errors.New("login: store, provider and identity mapping required")
	}
	if !path(c.login) || !path(c.logout) || c.failure != "" && !path(c.failure) {
		return nil, ErrReturn
	}

	ns := Hash(p.Issuer() + "\x00" + p.ClientID() + "\x00" + c.app)
	backend, err := store.OpenLogin(ctx, ns)
	if err != nil {
		return nil, err
	}
	return &Flow{cfg: c, auth: p, store: backend}, nil
}

func (m *Flow) Close() { m.store.Close() }
func (m *Flow) FailureRedirect(reason string) string {
	if m.cfg.failure == "" {
		return ""
	}
	u, _ := url.Parse(m.cfg.failure)
	q := u.Query()
	q.Set("reason", reason)
	u.RawQuery = q.Encode()
	return u.String()
}

type LoginRequest struct {
	Origin, ReturnTo, Binding string
	Reauth                    bool
}

type LoginResult struct{ RedirectURL, Binding string }

func (m *Flow) ReturnTo(v string) (string, error) {
	if v == "" {
		return m.cfg.login, nil
	}
	if !path(v) {
		return "", ErrReturn
	}
	return v, nil
}

func (m *Flow) Login(ctx context.Context, r LoginRequest) (LoginResult, error) {

	if !validURL(r.Origin, m.cfg.local) {
		return LoginResult{}, ErrOrigin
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

type CallbackRequest struct{ Origin, Binding, State, Code, Issuer, Error string }
type CallbackResult struct {
	RedirectURL string
	Identity    provider.Identity
	Subject     provider.Subject
	ProviderSID string
}

func (m *Flow) Callback(ctx context.Context, r CallbackRequest) (CallbackResult, error) {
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

	return CallbackResult{RedirectURL: s.ReturnTo, Identity: id, Subject: p.Key(), ProviderSID: p.SessionID}, nil
}

func (m *Flow) LogoutURL(ctx context.Context, origin, sid string, all, single bool) (string, bool) {
	if single {
		if p, ok := m.auth.(provider.LogoutProvider); ok {
			target, err := p.LogoutURL(ctx, provider.LogoutRequest{RedirectURI: origin + m.cfg.logout, SessionID: sid, All: all})
			if err == nil && validURL(target, m.cfg.local) {
				return target, true
			}
		}
	}
	return m.cfg.logout, single
}

func (m *Flow) BackchannelLogout(ctx context.Context, token string) (provider.LogoutEvent, error) {
	p, ok := m.auth.(provider.LogoutTokenVerifier)
	if !ok || token == "" || len(token) > 64<<10 {
		return provider.LogoutEvent{}, provider.ErrInvalid
	}
	e, err := p.VerifyLogoutToken(ctx, token)
	if err != nil || e == nil || e.Issuer != m.auth.Issuer() || e.TokenID == "" || e.Subject == "" && e.SessionID == "" {
		return provider.LogoutEvent{}, provider.ErrInvalid
	}

	return *e, nil
}
