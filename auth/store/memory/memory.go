// Package memory provides process-local session storage for single-instance apps.
package memory

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/lwbio/kit/auth/identity"
	flow "github.com/lwbio/kit/auth/login"
	"github.com/lwbio/kit/auth/session"
)

type Store struct {
	interval time.Duration
	capacity int
}

type Option func(*Store)

func WithCleanupInterval(d time.Duration) Option { return func(s *Store) { s.interval = d } }
func WithCapacity(n int) Option                  { return func(s *Store) { s.capacity = n } }
func NewStore(opts ...Option) *Store {
	s := &Store{time.Minute, 10000}
	for _, o := range opts {
		if o == nil {
			s.capacity = 0
			break
		}
		o(s)
	}
	return s
}

type entry struct {
	record                      session.Record
	expires, touched            time.Time
	userVersion, subjectVersion uint64
}

type login struct {
	state flow.LoginState
	until time.Time
}

type version struct {
	n     uint64
	until time.Time
}

type backend struct {
	mu       sync.Mutex
	sessions map[string]entry
	logins   map[string]map[string]login
	versions map[string]version
	active   map[string]time.Time
	until    map[string]time.Time
	capacity int
	cancel   context.CancelFunc
	done     chan struct{}
}

func (s *Store) open(ctx context.Context) (*backend, error) {
	if s == nil || s.interval <= 0 || s.capacity <= 0 {
		return nil, errors.New("memory: invalid cleanup interval or capacity")
	}
	ctx, cancel := context.WithCancel(ctx)
	b := &backend{
		capacity: s.capacity, sessions: map[string]entry{}, logins: map[string]map[string]login{},
		versions: map[string]version{}, active: map[string]time.Time{}, until: map[string]time.Time{},
		cancel: cancel, done: make(chan struct{}),
	}
	go func() {
		defer close(b.done)
		ticker := time.NewTicker(s.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case t := <-ticker.C:
				b.mu.Lock()
				b.clean(t)
				b.mu.Unlock()
			}
		}
	}()
	return b, nil
}

func (b *backend) Close() { b.cancel(); <-b.done }
func (b *backend) clean(now time.Time) {
	for k, e := range b.sessions {
		if !b.valid(e, now) {
			delete(b.sessions, k)
		}
	}
	for k, group := range b.logins {
		for id, l := range group {
			if !now.Before(l.until) {
				delete(group, id)
			}
		}
		if len(group) == 0 {
			delete(b.logins, k)
		}
	}
	for k, t := range b.until {
		if !now.Before(t) {
			delete(b.until, k)
			delete(b.active, k)
		}
	}
	for k, v := range b.versions {
		if !now.Before(v.until) {
			delete(b.versions, k)
		}
	}
}

var full = errors.New("memory: session capacity reached")

func (b *backend) SaveLogin(_ context.Context, k, id string, s flow.LoginState) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.logins) >= b.capacity {
		b.clean(time.Now())
	}
	g := b.logins[k]
	if g == nil {
		if len(b.logins) >= b.capacity {
			return full
		}
		g = map[string]login{}
		b.logins[k] = g
	}
	now := time.Now()
	for key, l := range g {
		if !now.Before(l.until) {
			delete(g, key)
		}
	}
	if len(g) >= flow.MaxLogins {
		return full
	}
	g[id] = login{s, now.Add(flow.LoginTTL)}
	return nil
}

func (b *backend) ConsumeLogin(_ context.Context, k, id string) (*flow.LoginState, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	g := b.logins[k]
	l := g[id]
	delete(g, id)
	if len(g) == 0 {
		delete(b.logins, k)
	}
	if !time.Now().Before(l.until) {
		return nil, nil
	}
	return &l.state, nil
}

func (b *backend) blocked(s session.Record, now time.Time) bool {
	if s.ProviderSID == "" {
		return false
	}
	return now.Before(b.until["sid:"+session.Index(s.Subject.Issuer, s.ProviderSID)]) || now.Before(b.until["pair:"+session.Index(s.Subject.Issuer, s.Subject.ID)+"."+session.Index(s.Subject.Issuer, s.ProviderSID)])
}

func (b *backend) valid(e entry, now time.Time) bool {
	s := e.record
	return now.Before(e.expires) && e.userVersion == b.versions["user:"+s.Identity.UserID].n && e.subjectVersion == b.versions["sub:"+session.Index(s.Subject.Issuer, s.Subject.ID)].n && !b.blocked(s, now)
}

func (b *backend) Create(_ context.Context, k, old string, s session.Record, l session.Limits) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	if b.blocked(s, now) {
		return identity.ErrInvalid
	}
	var oldest string
	var first time.Time
	count := 0
	for key, e := range b.sessions {
		if !b.valid(e, now) {
			delete(b.sessions, key)
			continue
		}
		if key != old && e.record.Identity.UserID == s.Identity.UserID {
			count++
			if first.IsZero() || e.record.Created.Before(first) {
				first = e.record.Created
				oldest = key
			}
		}
	}
	_, replace := b.sessions[old]
	if l.MaxSessions > 0 && count >= l.MaxSessions {
		delete(b.sessions, oldest)
	} else if !replace && len(b.sessions) >= b.capacity {
		return full
	}
	delete(b.sessions, old)
	b.sessions[k] = entry{s, now.Add(l.Idle), now, b.versions["user:"+s.Identity.UserID].n, b.versions["sub:"+session.Index(s.Subject.Issuer, s.Subject.ID)].n}
	return nil
}

func (b *backend) Restore(_ context.Context, k string, l session.Limits) (*session.Record, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	e := b.sessions[k]
	deadline := e.record.Created.Add(l.Absolute)
	if !b.valid(e, now) || !now.Before(deadline) {
		delete(b.sessions, k)
		return nil, nil
	}
	if now.Sub(e.touched) >= l.Renewal {
		e.touched = now
		e.expires = now.Add(l.Idle)
		if e.expires.After(deadline) {
			e.expires = deadline
		}
		b.sessions[k] = e
	}
	return &e.record, nil
}

func (b *backend) Revoke(_ context.Context, k string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.sessions, k)
	return nil
}

func (b *backend) bump(key string, d time.Duration) {
	b.versions[key] = version{b.versions[key].n + 1, time.Now().Add(d)}
}

func (b *backend) RevokeUser(_ context.Context, id string, d time.Duration) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.bump("user:"+id, d)
	return nil
}

func (b *backend) Logout(_ context.Context, e identity.LogoutEvent, d time.Duration) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	key := "event:" + session.Index(e.Issuer, e.TokenID)
	if now.Before(b.until[key]) {
		return nil
	}
	b.until[key] = now.Add(d)
	switch {
	case e.SessionID == "":
		b.bump("sub:"+session.Index(e.Issuer, e.Subject), d)
	case e.Subject == "":
		b.until["sid:"+session.Index(e.Issuer, e.SessionID)] = now.Add(d)
	default:
		b.until["pair:"+session.Index(e.Issuer, e.Subject)+"."+session.Index(e.Issuer, e.SessionID)] = now.Add(d)
	}
	return nil
}

func (b *backend) ActiveSince(_ context.Context, k string) (time.Time, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if time.Now().Before(b.until["status:"+k]) {
		return b.active["status:"+k], nil
	}
	return time.Time{}, nil
}

func (b *backend) MarkActive(_ context.Context, k string, d time.Duration) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	key := "status:" + k
	if d == 0 {
		delete(b.active, key)
		delete(b.until, key)
	} else {
		b.active[key] = time.Now()
		b.until[key] = time.Now().Add(d)
	}
	return nil
}

func (s *Store) OpenLogin(ctx context.Context, ns string) (flow.Backend, error) { return s.open(ctx) }
func (s *Store) Open(ctx context.Context, ns string) (session.Backend, error)   { return s.open(ctx) }
