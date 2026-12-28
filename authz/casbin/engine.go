package casbin

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/casbin/casbin/v2"
	"github.com/casbin/casbin/v2/model"
	"github.com/lwbio/kit/auth/identity"
	"github.com/lwbio/kit/authz"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type PolicySnapshot = authz.PolicySnapshot
type PolicySource = authz.PolicySource
type Rule = authz.Rule

type policyConfig struct {
	target                                        string
	Source                                        PolicySource
	RefreshInterval, RefreshTimeout, MaxStaleness time.Duration
}

type snapshot struct {
	engine *casbin.Enforcer
	exact  map[string]bool
	loaded time.Time
}

type Engine struct {
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	mu      sync.Mutex
	last    error
	cfg     policyConfig
	current atomic.Pointer[snapshot]
}

const baseModel = `[request_definition]
r = sub, obj, act, parent
[policy_definition]
p = sub, obj, act, eft
[policy_effect]
e = some(where (p.eft == allow)) && !some(where (p.eft == deny))
`
const userModel = baseModel + `[role_definition]
g = _, _
[matchers]
m = g(r.sub, p.sub) && r.obj == p.obj && r.act == p.act
`
const serviceModel = baseModel + `[matchers]
m = r.sub == p.sub && (r.obj == p.obj || (r.parent == p.obj && (p.eft == "deny" || r.act == "invoke"))) && p.act == "invoke"
`

func buildSnapshot(s PolicySnapshot, user bool, target string) (*snapshot, error) {
	text := serviceModel
	if user {
		text = userModel
	}
	if ((user || target != "") && len(s.ExactMethods) > 0) || (!user && len(s.Groups) > 0) {
		return nil, errors.New("casbin: policy snapshot for wrong model")
	}
	m, err := model.NewModelFromString(text)
	if err != nil {
		return nil, err
	}
	e, err := casbin.NewEnforcer(m)
	if err != nil {
		return nil, err
	}
	for _, g := range s.Groups {
		if !strings.HasPrefix(g[1], "role:") || (!strings.HasPrefix(g[0], "user:") && !strings.HasPrefix(g[0], "role:")) {
			return nil, errors.New("casbin: invalid role mapping")
		}
		if _, err = e.AddGroupingPolicy(g[0], g[1]); err != nil {
			return nil, err
		}
	}
	for _, r := range s.Rules {
		if r.Subject == "" || r.Object == "" || r.Action == "" {
			return nil, errors.New("casbin: incomplete rule")
		}
		if user {
			if !strings.HasPrefix(r.Subject, "role:") && !strings.HasPrefix(r.Subject, "user:") {
				return nil, errors.New("casbin: invalid user subject")
			}
		} else if target != "" {
			caller, ok := strings.CutPrefix(r.Subject, "service:")
			if !ok || !identity.ValidActorID(caller) || r.Action != "invoke" || r.Object != target {
				return nil, errors.New("casbin: invalid service ACL rule")
			}
		} else if !strings.HasPrefix(r.Subject, "service:") || r.Action != "invoke" || (!protoreflect.FullName(r.Object).IsValid() && serviceOf(r.Object) == "") {
			return nil, errors.New("casbin: invalid service rule")
		}
		effect := "allow"
		if r.Deny {
			effect = "deny"
		}
		if _, err = e.AddPolicy(r.Subject, r.Object, r.Action, effect); err != nil {
			return nil, err
		}
	}
	next := &snapshot{engine: e, exact: map[string]bool{}, loaded: time.Now()}
	for _, method := range s.ExactMethods {
		if serviceOf(method) == "" {
			return nil, fmt.Errorf("casbin: invalid method %q", method)
		}
		next.exact[method] = true
	}
	return next, nil
}

func serviceOf(op string) string {
	service, method, ok := strings.Cut(strings.TrimPrefix(op, "/"), "/")
	if !strings.HasPrefix(op, "/") || !ok || !protoreflect.FullName(service).IsValid() || !protoreflect.Name(method).IsValid() {
		return ""
	}
	return service
}

func (s *Engine) load(ctx context.Context, user bool) error {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.RefreshTimeout)
	defer cancel()
	rules, err := s.cfg.Source(ctx)
	if err != nil {
		return err
	}
	next, err := buildSnapshot(rules, user, s.cfg.target)
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	s.current.Store(next)
	return nil
}

func (p *snapshot) tuple(sub, obj, act string) []any {
	parent := ""
	if strings.HasPrefix(sub, "service:") {
		if act != "invoke" {
			// Invalid actions cannot match any service rule.
			return []any{"", "", "", ""}
		}
		parent = serviceOf(obj)
		if p.exact[obj] {
			act = "exact"
		}
	}
	return []any{sub, obj, act, parent}
}

func (p *snapshot) Enforce(ctx context.Context, sub, obj, act string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return p.engine.Enforce(p.tuple(sub, obj, act)...)
}

func (p *snapshot) BatchEnforce(ctx context.Context, requests []authz.DecisionRequest) ([]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows := make([][]any, len(requests))
	for i, r := range requests {
		rows[i] = p.tuple(r.Subject, r.Object, r.Action)
	}
	return p.engine.BatchEnforce(rows)
}

type Option func(*policyConfig)

func WithRefreshInterval(d time.Duration) Option {
	return func(c *policyConfig) { c.RefreshInterval = d }
}

func WithRefreshTimeout(d time.Duration) Option {
	return func(c *policyConfig) { c.RefreshTimeout = d }
}

func WithMaxStaleness(d time.Duration) Option { return func(c *policyConfig) { c.MaxStaleness = d } }
func NewUser(ctx context.Context, source PolicySource, opts ...Option) (*Engine, error) {
	return newEngine(ctx, true, "", source, opts)
}

func NewService(ctx context.Context, source PolicySource, opts ...Option) (*Engine, error) {
	return newEngine(ctx, false, "", source, opts)
}

func NewServiceACL(ctx context.Context, target string, source PolicySource, opts ...Option) (*Engine, error) {
	if !identity.ValidActorID(target) || strings.ContainsAny(target, "/*:") {
		return nil, errors.New("casbin: invalid service target")
	}
	return newEngine(ctx, false, target, source, opts)
}

func newEngine(ctx context.Context, user bool, target string, source PolicySource, opts []Option) (*Engine, error) {
	if source == nil {
		return nil, errors.New("casbin: missing policy source")
	}
	p := policyConfig{Source: source, target: target, RefreshInterval: time.Minute, RefreshTimeout: 5 * time.Second, MaxStaleness: 10 * time.Minute}
	for _, o := range opts {
		if o == nil {
			return nil, errors.New("casbin: nil option")
		}
		o(&p)
	}
	if p.RefreshInterval <= 0 || p.RefreshTimeout <= 0 || p.MaxStaleness <= p.RefreshInterval {
		return nil, errors.New("casbin: invalid refresh settings")
	}
	e := &Engine{cfg: p}
	if err := e.load(ctx, user); err != nil {
		return nil, err
	}
	e.ctx, e.cancel = context.WithCancel(ctx)
	e.wg.Go(func() {
		t := time.NewTicker(p.RefreshInterval)
		defer t.Stop()
		for {
			select {
			case <-e.ctx.Done():
				return
			case <-t.C:
				err := e.load(e.ctx, user)
				e.mu.Lock()
				e.last = err
				e.mu.Unlock()
			}
		}
	})
	return e, nil
}

func (e *Engine) Close()           { e.cancel(); e.wg.Wait() }
func (e *Engine) LastError() error { e.mu.Lock(); defer e.mu.Unlock(); return e.last }
func (e *Engine) Ready() bool      { _, err := e.snapshot(); return err == nil }
func (e *Engine) snapshot() (*snapshot, error) {
	p := e.current.Load()
	if e.ctx.Err() != nil || p == nil || time.Since(p.loaded) >= e.cfg.MaxStaleness {
		return nil, errors.New("casbin: no current policy")
	}
	return p, nil
}

func (e *Engine) Revision() time.Time { return e.current.Load().loaded }
func (e *Engine) Enforce(ctx context.Context, r authz.DecisionRequest) (bool, error) {
	p, err := e.snapshot()
	if err != nil {
		return false, err
	}
	if e.cfg.target != "" {
		r.Object = e.cfg.target
	}
	return p.Enforce(ctx, r.Subject, r.Object, r.Action)
}

func (e *Engine) BatchEnforce(ctx context.Context, rs []authz.DecisionRequest) ([]bool, error) {
	p, err := e.snapshot()
	if err != nil {
		return nil, err
	}
	if e.cfg.target != "" {
		rs = slices.Clone(rs)
		for i := range rs {
			rs[i].Object = e.cfg.target
		}
	}
	return p.BatchEnforce(ctx, rs)
}
