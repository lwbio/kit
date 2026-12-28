// Package declaration compiles the authentication requirements shared by all transports.
package declaration

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	v1 "github.com/lwbio/kit/authz/authzpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type Method struct {
	FullName    string `json:"method"`
	RequireUser bool   `json:"require_user"`

	Permissions  []string `json:"permissions,omitempty"`
	Match        v1.Match `json:"match,omitempty"`
	ClientStream bool     `json:"client_stream,omitempty"`
	ServerStream bool     `json:"server_stream,omitempty"`
}

var codePattern = regexp.MustCompile(`^[a-z][a-z0-9_-]*(\.[a-z][a-z0-9_-]*)+$`)

// Registered legacy extensions and unlinked security options must never be read as defaults.
func validateOptions(opts proto.Message) error {
	if opts == nil {
		return nil
	}
	m := opts.ProtoReflect()
	var invalid protoreflect.FullName
	m.Range(func(f protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		name := string(f.FullName())
		if strings.HasPrefix(name, "kit.auth.") || strings.HasPrefix(name, "identity.v1.") || f.Name() == "uninterpreted_option" {
			invalid = f.FullName()
			return false
		}
		return true
	})
	if invalid != "" {
		return fmt.Errorf("unsupported option %s", invalid)
	}
	for b := m.GetUnknown(); len(b) > 0; {
		num, _, n := protowire.ConsumeField(b)
		if n < 0 {
			return fmt.Errorf("malformed options")
		}
		if num >= 51001 && num <= 51004 || num >= 53001 && num <= 53007 || num >= 53101 && num <= 53106 {
			return fmt.Errorf("unresolved security option %d", num)
		}
		b = b[n:]
	}
	return nil
}

// Describe resolves inherited options even when an override is explicitly false.
func Describe(d protoreflect.MethodDescriptor) (Method, error) {
	if d == nil {
		return Method{}, fmt.Errorf("nil method")
	}
	s := d.Parent().Options()
	opts := d.Options()
	m := Method{FullName: "/" + string(d.Parent().FullName()) + "/" + string(d.Name()), ClientStream: d.IsStreamingClient(), ServerStream: d.IsStreamingServer()}
	if e := validateOptions(s); e != nil {
		return m, e
	}
	if e := validateOptions(opts); e != nil {
		return m, e
	}
	m.RequireUser = proto.GetExtension(s, v1.E_AllRequireUser).(bool)
	override := proto.HasExtension(opts, v1.E_RequireUser)
	if override {
		m.RequireUser = proto.GetExtension(opts, v1.E_RequireUser).(bool)
	}
	if !proto.HasExtension(opts, v1.E_Permission) {
		return m, nil
	}
	if override && !m.RequireUser {
		return m, fmt.Errorf("permission conflicts with require_user=false")
	}
	m.RequireUser = true
	p := proto.GetExtension(opts, v1.E_Permission).(*v1.Permission)
	if len(p.GetPermissions()) == 0 || p.GetMatch() != v1.Match_ALL && p.GetMatch() != v1.Match_ANY {
		return m, fmt.Errorf("invalid permission requirement")
	}
	seen := map[string]bool{}
	for _, code := range p.Permissions {
		if seen[code] || !codePattern.MatchString(code) {
			return m, fmt.Errorf("invalid or duplicate permission %q", code)
		}
		seen[code] = true
	}
	m.Permissions = slices.Clone(p.Permissions)
	m.Match = p.Match
	return m, nil
}

// Compile validates a closed set of explicitly linked service descriptors.
func Compile(services ...protoreflect.ServiceDescriptor) (*Contract, error) {
	if len(services) == 0 {
		return nil, fmt.Errorf("missing service")
	}
	c := &Contract{methods: map[string]Method{}}
	for _, svc := range services {
		if svc == nil || !svc.FullName().IsValid() || svc.Methods().Len() == 0 {
			return nil, fmt.Errorf("missing service or methods")
		}
		for i := 0; i < svc.Methods().Len(); i++ {
			m, e := Describe(svc.Methods().Get(i))
			if e != nil {
				return nil, fmt.Errorf("%s: %w", m.FullName, e)
			}
			if _, ok := c.methods[m.FullName]; ok {
				return nil, fmt.Errorf("duplicate method %s", m.FullName)
			}
			c.methods[m.FullName] = m
		}
	}
	return c, nil
}

// Contract is immutable after compilation.
type Contract struct{ methods map[string]Method }

func (c *Contract) Lookup(method string) (Method, error) {
	if c != nil {
		if m, ok := c.methods[method]; ok {
			m.Permissions = slices.Clone(m.Permissions)
			return m, nil
		}
	}
	return Method{}, fmt.Errorf("unknown RPC method %q", method)
}

// Methods returns a stable independent copy for review and generation.
func (c *Contract) Methods() []Method {
	out := make([]Method, 0, len(c.methods))
	for name := range c.methods {
		m, _ := c.Lookup(name)
		out = append(out, m)
	}
	slices.SortFunc(out, func(a, b Method) int { return strings.Compare(a.FullName, b.FullName) })
	return out
}
func Valid(code string) bool { return codePattern.MatchString(code) }
