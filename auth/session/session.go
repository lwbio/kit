package session

import (
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"time"

	"github.com/lwbio/kit/auth/identity"
	"golang.org/x/sync/singleflight"
)

var (
	ErrDisabled = identity.ErrDisabled
)

type config struct {
	conflict bool
	Limits
	app          string
	skip         bool
	check, stale time.Duration
	status       identity.UserStatusProvider
}

type Option func(*config)

func WithIdleTimeout(v time.Duration) Option         { return func(c *config) { c.Idle = v } }
func WithAbsoluteTimeout(v time.Duration) Option     { return func(c *config) { c.Absolute = v } }
func WithRenewalInterval(v time.Duration) Option     { return func(c *config) { c.Renewal = v } }
func WithMaxSessions(n int) Option                   { return func(c *config) { c.MaxSessions = n } }
func WithStatusCheckInterval(v time.Duration) Option { return func(c *config) { c.check = v } }
func WithStatusMaxStaleness(v time.Duration) Option  { return func(c *config) { c.stale = v } }
func WithUserStatusProvider(s identity.UserStatusProvider) Option {
	return func(c *config) {
		if c.status != nil || s == nil {
			c.conflict = true
		}
		c.status = s
	}
}

// WithDefaultUserStatusProvider supplies a fallback when applied after explicit settings.
func WithDefaultUserStatusProvider(s identity.UserStatusProvider) Option {
	return func(c *config) {
		if !c.skip && c.status == nil {
			c.status = s
		}
	}
}

// WithoutUserStatusCheck explicitly disables disabled-account detection by polling.
func WithoutUserStatusCheck() Option { return func(c *config) { c.skip = true } }

type Manager struct {
	cfg    config
	store  Backend
	checks singleflight.Group
}

func WithAppID(id string) Option {
	return func(c *config) {
		if c.app != "" && c.app != id {
			c.conflict = true
		}
		c.app = id
	}
}
func New(ctx context.Context, store Store, opts ...Option) (*Manager, error) {
	c := config{
		Limits: Limits{Idle: 2 * time.Hour, Absolute: 24 * time.Hour, MaxSessions: 5},
		check:  5 * time.Minute, stale: 10 * time.Minute,
	}
	for _, o := range opts {
		if o == nil {
			return nil, errors.New("session: nil option")
		}
		o(&c)
		if c.conflict {
			return nil, errors.New("session: conflicting configuration")
		}
	}

	if store == nil || strings.TrimSpace(c.app) == "" {
		return nil, errors.New("session: app ID and store required")
	}
	if c.skip && c.status != nil {
		return nil, errors.New("session: conflicting status options")
	}
	if !c.skip && c.status == nil {
		return nil, errors.New("session: account status provider required")
	}
	if c.Renewal == 0 {
		c.Renewal = min(5*time.Minute, c.Idle/2)
	}
	if c.MaxSessions < 0 || c.Renewal < time.Millisecond || c.Renewal >= c.Idle || c.Idle > c.Absolute || c.check < time.Millisecond || c.stale < c.check {
		return nil, errors.New("session: invalid limits")
	}

	ns := Hash(c.app)
	backend, err := store.Open(ctx, ns)
	if err != nil {
		return nil, err
	}
	return &Manager{cfg: c, store: backend}, nil
}

func (m *Manager) Close()      { m.store.Close() }
func (m *Manager) MaxAge() int { return max(1, int(m.cfg.Absolute/time.Second)) }

func (m *Manager) AppID() string { return m.cfg.app }

type Input struct {
	Identity    identity.Identity
	Subject     identity.Subject
	ProviderSID string
	Previous    string
}

func (m *Manager) Create(ctx context.Context, r Input) (string, error) {
	if strings.TrimSpace(r.Identity.UserID) == "" {
		return "", identity.ErrInvalid
	}
	if r.Subject.ID == "" {
		r.Subject = identity.Subject{Issuer: "local", ID: r.Identity.UserID}
	}
	if r.Subject.Issuer == "" {
		return "", identity.ErrInvalid
	}
	record := Record{Identity: r.Identity, Subject: r.Subject, ProviderSID: r.ProviderSID}
	if err := m.active(ctx, record, true); err != nil {
		return "", err
	}
	record.Created = time.Now()
	key := rand.Text()
	if r.Previous != "" {
		r.Previous = Hash(r.Previous)
	}
	if err := m.store.Create(ctx, Hash(key), r.Previous, record, m.cfg.Limits); err != nil {
		return "", err
	}

	return key, nil
}

func (m *Manager) Revoke(ctx context.Context, id string) error { return m.store.Revoke(ctx, Hash(id)) }
func (m *Manager) Logout(ctx context.Context, event identity.LogoutEvent) error {
	if event.Issuer == "" || event.TokenID == "" || event.Subject == "" && event.SessionID == "" {
		return identity.ErrInvalid
	}
	return m.store.Logout(ctx, event, m.cfg.Absolute)
}

func (m *Manager) active(ctx context.Context, r Record, force bool) error {
	if m.cfg.skip {
		return nil
	}
	k := Hash(Index(r.Subject.Issuer, r.Subject.ID) + "\x00" + r.Subject.Organization + "\x00" + r.Identity.UserID)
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
		if err != nil || status == identity.StatusUnknown {
			return nil, identity.ErrUnavailable
		}
		switch status {
		case identity.StatusActive:
			return nil, m.store.MarkActive(ctx, k, m.cfg.stale)
		case identity.StatusDeleted, identity.StatusDisabled:
			if err = m.RevokeUser(ctx, r.Identity.UserID); err != nil {
				return nil, err
			}
			if err = m.store.MarkActive(ctx, k, 0); err != nil {
				return nil, err
			}
			return nil, ErrDisabled
		default:
			return nil, identity.ErrUnavailable
		}
	}
	if force {
		_, err := check()
		return err
	}
	_, err, _ := m.checks.Do(k, check)
	if errors.Is(err, identity.ErrUnavailable) && time.Since(cached) < m.cfg.stale {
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
