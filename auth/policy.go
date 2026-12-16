package auth

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/casbin/casbin/v2"
	"github.com/casbin/casbin/v2/model"
	v1 "github.com/lwbio/kit/auth/api/v1"
	"github.com/lwbio/kit/auth/authpb"
	"github.com/lwbio/kit/auth/provider"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

type credential uint8

const (
	credentialAuto credential = iota
	credentialSession
	credentialProtocol
)

// OperationPolicy describes a BFF method. No permissions and Public=false means login only.
type OperationPolicy struct {
	Operation   string
	Public      bool
	Permissions []string
	Match       authpb.Match
	credential  credential
}

var permissionCode = regexp.MustCompile(`^[a-z][a-z0-9_-]*(\.[a-z][a-z0-9_-]*)+$`)

func annotated(m protoreflect.MethodDescriptor) bool {
	o := m.Options()
	return proto.HasExtension(o, authpb.E_Public) || proto.HasExtension(o, authpb.E_Authenticated) || proto.HasExtension(o, authpb.E_Permission)
}

func compileMethod(m protoreflect.MethodDescriptor) (OperationPolicy, error) {
	p := OperationPolicy{Operation: "/" + string(m.Parent().FullName()) + "/" + string(m.Name())}
	o := m.Options()
	n := 0
	for _, x := range []protoreflect.ExtensionType{authpb.E_Public, authpb.E_Authenticated, authpb.E_Permission} {
		if proto.HasExtension(o, x) {
			n++
		}
	}
	if n != 1 {
		return p, errors.New("declare exactly one of public, authenticated or permission")
	}
	if proto.HasExtension(o, authpb.E_Public) {
		p.Public = proto.GetExtension(o, authpb.E_Public).(bool)
		if !p.Public {
			return p, errors.New("public must be true")
		}
	} else if proto.HasExtension(o, authpb.E_Authenticated) {
		if !proto.GetExtension(o, authpb.E_Authenticated).(bool) {
			return p, errors.New("authenticated must be true")
		}
	} else {
		v := proto.GetExtension(o, authpb.E_Permission).(*authpb.Permission)
		if len(v.GetPermissions()) == 0 {
			return p, errors.New("empty permissions")
		}
		p.Match = v.GetMatch()
		if p.Match != authpb.Match_ALL && p.Match != authpb.Match_ANY {
			return p, errors.New("invalid permission match")
		}
		for _, code := range v.GetPermissions() {
			if !permissionCode.MatchString(code) {
				return p, fmt.Errorf("invalid permission %q", code)
			}
		}
		p.Permissions = slices.Clone(v.GetPermissions())
	}
	return p, nil
}

// One annotated method opts the entire service into startup validation.
func compilePolicies(files *protoregistry.Files, web bool) (map[string]OperationPolicy, error) {
	policies := make(map[string]OperationPolicy)
	var failures []string
	files.RangeFiles(func(f protoreflect.FileDescriptor) bool {
		for i := 0; i < f.Services().Len(); i++ {
			methods := f.Services().Get(i).Methods()
			selected := false
			for j := 0; j < methods.Len(); j++ {
				if annotated(methods.Get(j)) {
					selected = true
					break
				}
			}
			if !selected {
				continue
			}
			for j := 0; j < methods.Len(); j++ {
				p, err := compileMethod(methods.Get(j))
				if err != nil {
					failures = append(failures, fmt.Sprintf("%s: %v", p.Operation, err))
					continue
				}
				switch p.Operation {
				case v1.OperationAuthServiceBackchannelLogout, v1.OperationAuthServiceCallback:
					p.credential = credentialProtocol
				case v1.OperationAuthServiceMe, v1.OperationAuthServiceLogin, v1.OperationAuthServiceLogout, v1.OperationAuthServiceLogoutAll, v1.OperationAuthServicePermissions:
					p.credential = credentialSession
				}
				if !web && p.credential != credentialAuto {
					continue
				}
				policies[p.Operation] = p
			}
		}
		return true
	})
	if len(failures) > 0 {
		slices.Sort(failures)
		return nil, fmt.Errorf("auth: invalid BFF policies:\n%s", strings.Join(failures, "\n"))
	}
	return policies, nil
}

func (a *Auth) Operations() []OperationPolicy {
	out := make([]OperationPolicy, 0, len(a.operations))
	for _, p := range a.operations {
		p.Permissions = slices.Clone(p.Permissions)
		out = append(out, p)
	}
	slices.SortFunc(out, func(x, y OperationPolicy) int { return strings.Compare(x.Operation, y.Operation) })
	return out
}

func (a *Auth) Permissions() []string {
	codes := slices.Clone(a.extra)
	for _, p := range a.operations {
		codes = append(codes, p.Permissions...)
	}
	slices.Sort(codes)
	return slices.Compact(codes)
}

// Authorizer checks a verified subject against an object and action.
// A false decision denies access. Errors indicate an unavailable decision.
type Authorizer interface {
	Enforce(context.Context, string, string, string) (bool, error)
}

type DecisionRequest = provider.DecisionRequest
type BatchAuthorizer interface {
	BatchEnforce(context.Context, []DecisionRequest) ([]bool, error)
}

func (f AuthorizerFunc) Enforce(ctx context.Context, s, o, a string) (bool, error) {
	if f == nil {
		return false, errors.New("auth: nil authorizer")
	}
	return f(ctx, s, o, a)
}

type AuthorizerFunc func(ctx context.Context, subject, object, action string) (bool, error)

// PolicySource returns a complete snapshot. Return an error on partial reads.
type PolicySource func(context.Context) (PolicySnapshot, error)
type PolicySnapshot struct {
	Rules []Rule
	// Group pairs are [member, role]. Only user RBAC permits grouping.
	Groups [][2]string
	// ExactMethods require a method grant even when the service is allowed.
	ExactMethods []string
}

type Rule struct {
	Subject, Object, Action string
	Deny                    bool
}

// WithPolicySource loads and periodically refreshes a local policy snapshot.
func WithPolicySource(source PolicySource) Option {
	return func(c *config) error {
		if source == nil || c.Policy.Source != nil {
			return errors.New("auth: nil or duplicate policy source")
		}
		c.Policy.Source = source
		return nil
	}
}

// WithEnforce authorizes remotely. It is mutually exclusive with WithPolicySource.
func WithEnforce(enforce Authorizer) Option {
	return func(c *config) error {
		if enforce == nil || c.Policy.Enforce != nil {
			return errors.New("auth: nil or duplicate authorizer")
		}
		c.Policy.Enforce = enforce
		return nil
	}
}

// WithPolicyRefreshInterval sets the time between local policy refreshes.
func WithPolicyRefreshInterval(interval time.Duration) Option {
	return func(c *config) error { c.Policy.RefreshInterval = interval; return nil }
}

// WithPolicyRefreshTimeout limits each snapshot load, including the initial load.
func WithPolicyRefreshTimeout(timeout time.Duration) Option {
	return func(c *config) error { c.Policy.RefreshTimeout = timeout; return nil }
}

// WithPolicyMaxStaleness limits how long a previously loaded snapshot is usable.
func WithPolicyMaxStaleness(age time.Duration) Option {
	return func(c *config) error { c.Policy.MaxStaleness = age; return nil }
}

type policyConfig struct {
	Source                                        PolicySource
	Enforce                                       Authorizer
	RefreshInterval, RefreshTimeout, MaxStaleness time.Duration
}

type snapshot struct {
	engine *casbin.Enforcer
	exact  map[string]bool
	loaded time.Time
}

type policyStore struct {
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

func buildSnapshot(s PolicySnapshot, user bool) (*snapshot, error) {
	text := serviceModel
	if user {
		text = userModel
	}
	if (user && len(s.ExactMethods) > 0) || (!user && len(s.Groups) > 0) {
		return nil, errors.New("auth: policy snapshot for wrong model")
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
			return nil, errors.New("auth: invalid role mapping")
		}
		if _, err = e.AddGroupingPolicy(g[0], g[1]); err != nil {
			return nil, err
		}
	}
	for _, r := range s.Rules {
		if r.Subject == "" || r.Object == "" || r.Action == "" {
			return nil, errors.New("auth: incomplete rule")
		}
		if user {
			if !strings.HasPrefix(r.Subject, "role:") && !strings.HasPrefix(r.Subject, "user:") {
				return nil, errors.New("auth: invalid user subject")
			}
		} else if !strings.HasPrefix(r.Subject, "service:") || r.Action != "invoke" || (!protoreflect.FullName(r.Object).IsValid() && serviceOf(r.Object) == "") {
			return nil, errors.New("auth: invalid service rule")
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
			return nil, fmt.Errorf("auth: invalid method %q", method)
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

func (s *policyStore) load(ctx context.Context, user bool) error {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.RefreshTimeout)
	defer cancel()
	rules, err := s.cfg.Source(ctx)
	if err != nil {
		return err
	}
	next, err := buildSnapshot(rules, user)
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	s.current.Store(next)
	return nil
}

func (s *policyStore) decision() (Authorizer, error) {
	if s.cfg.Enforce != nil {
		return s.cfg.Enforce, nil
	}
	p := s.current.Load()
	if p == nil || time.Since(p.loaded) >= s.cfg.MaxStaleness {
		return nil, errors.New("auth: no current policy")
	}
	return p, nil
}

func (p *snapshot) tuple(sub, obj, act string) []any {
	parent := ""
	if strings.HasPrefix(sub, "service:") {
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

func (p *snapshot) BatchEnforce(ctx context.Context, requests []DecisionRequest) ([]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows := make([][]any, len(requests))
	for i, r := range requests {
		rows[i] = p.tuple(r.Subject, r.Object, r.Action)
	}
	return p.engine.BatchEnforce(rows)
}
