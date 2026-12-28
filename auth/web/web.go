package web

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"net/url"

	khttp "github.com/go-kratos/kratos/v3/transport/http"
	v1 "github.com/lwbio/kit/auth/api/v1"
	"github.com/lwbio/kit/auth/login"
	"github.com/lwbio/kit/auth/provider"
	"github.com/lwbio/kit/auth/session"
)

type Store interface {
	session.Store
	login.Store
}

// LogoutProvider builds the redirect for an optional single logout.
type LogoutProvider interface {
	LogoutURL(context.Context, string, string, bool, bool) (string, bool)
}

type config struct {
	construction     bool
	app, origin      string
	allowed, proxies []string
	trusted          []netip.Prefix
	local            bool
	status           provider.UserStatusProvider
	skip             bool
	logout           LogoutProvider
	sessionOpts      []session.Option
	loginOpts        []login.Option
}

type Option func(*config)

var ErrOrigin = errors.New("web: invalid origin")

func WithOrigin(v string) Option { return func(c *config) { c.origin = v } }
func WithAllowedOrigins(v ...string) Option {
	return func(c *config) { c.allowed = append(c.allowed, v...) }
}

func WithTrustedProxies(v ...string) Option {
	return func(c *config) { c.proxies = append(c.proxies, v...) }
}

func WithLocalDevelopment() Option { return func(c *config) { c.local = true } }
func localHost(h string) bool      { return h == "localhost" || net.ParseIP(h).IsLoopback() }
func validURL(raw string, local bool) bool {
	u, e := url.Parse(raw)
	return e == nil && u.Hostname() != "" && u.User == nil && u.Fragment == "" && (u.Scheme == "https" || local && u.Scheme == "http" && localHost(u.Hostname()))
}

func WithAppID(id string) Option { return func(c *config) { c.construction = true; c.app = id } }
func WithSingleLogout(f LogoutProvider) Option {
	return func(c *config) {
		if f == nil {
			panic("web: nil logout provider")
		}
		c.logout = f
	}
}
func WithSessionOptions(opts ...session.Option) Option {
	return func(c *config) { c.construction = true; c.sessionOpts = append(c.sessionOpts, opts...) }
}

func WithLoginOptions(opts ...login.Option) Option {
	return func(c *config) { c.construction = true; c.loginOpts = append(c.loginOpts, opts...) }
}

func WithUserStatusProvider(s provider.UserStatusProvider) Option {
	return func(c *config) { c.construction = true; c.status = s }
}

func WithoutUserStatusCheck() Option { return func(c *config) { c.construction = true; c.skip = true } }

type Web struct {
	cfg     config
	session *session.Manager
	flow    *login.Flow
	owned   bool
}

func configure(opts []Option) (*Web, error) {
	c := config{}
	for _, o := range opts {
		if o == nil {
			return nil, errors.New("web: nil option")
		}
		o(&c)
	}
	if c.origin != "" {
		if len(c.allowed) > 0 {
			return nil, ErrOrigin
		}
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

	return &Web{cfg: c}, nil
}

// New owns the login and session backends, but never the caller's Redis client.
func New(ctx context.Context, p provider.Authenticator, store Store, opts ...Option) (*Web, error) {
	w, err := configure(opts)
	if err != nil {
		return nil, err
	}
	c := w.cfg
	if p == nil || store == nil || c.logout != nil || c.skip && c.status != nil {
		return nil, errors.New("web: invalid login configuration")
	}
	if c.app == "" {
		return nil, errors.New("web: missing app ID")
	}
	if c.skip {
		c.sessionOpts = append(c.sessionOpts, session.WithoutUserStatusCheck())
	} else if c.status != nil {
		c.sessionOpts = append(c.sessionOpts, session.WithUserStatusProvider(c.status))
	} else if status, ok := p.(provider.UserStatusProvider); ok {
		c.sessionOpts = append(c.sessionOpts, session.WithDefaultUserStatusProvider(status))
	}
	w.session, err = session.New(ctx, store, append(c.sessionOpts, session.WithAppID(c.app))...)
	if err != nil {
		return nil, err
	}
	if c.local {
		c.loginOpts = append(c.loginOpts, login.WithLocalDevelopment())
	}
	w.flow, err = login.New(ctx, p, store, append(c.loginOpts, login.WithAppID(c.app))...)
	if err != nil {
		w.session.Close()
		return nil, err
	}
	w.cfg.logout = w.flow
	w.owned = true
	return w, nil
}

// NewSession borrows an existing manager. Invalid wiring fails at startup.
func NewSession(m *session.Manager, opts ...Option) *Web {
	w, err := configure(opts)
	if err != nil {
		panic(err)
	}
	if w.cfg.construction {
		panic("web: configure the borrowed manager and login flow directly")
	}
	if m == nil {
		panic("web: missing session manager")
	}
	w.session = m
	return w
}

func (w *Web) Close() {
	if w.owned {
		w.flow.Close()
		w.session.Close()
	}
}

func (w *Web) AppID() string { return w.session.AppID() }
func (w *Web) Register(s *khttp.Server) {
	if w.flow != nil {
		v1.RegisterLoginServiceHTTPServer(s, &httpService{w})
	}
	v1.RegisterSessionServiceHTTPServer(s, &httpService{w})
}

func LoginService(f *login.Flow, m *session.Manager, opts ...Option) v1.LoginServiceHTTPServer {
	if f == nil {
		panic("web: nil login flow")
	}
	w := NewSession(m, opts...)
	if w.cfg.logout != nil {
		panic("web: single logout belongs to SessionService")
	}
	w.flow = f
	return &httpService{w}
}

func SessionService(m *session.Manager, opts ...Option) v1.SessionServiceHTTPServer {
	return &httpService{NewSession(m, opts...)}
}

// Origin accepts forwarded values only from a configured peer and then checks
// the resulting external origin against the application's exact allowlist.
func (m *Web) Origin(remote, scheme, host, forwardScheme, forwardHost string) (string, error) {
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

func (m *Web) checkOrigin(v string) (string, error) {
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
