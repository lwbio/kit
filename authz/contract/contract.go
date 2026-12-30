// Package contract builds deterministic, service permission trees.
package contract

import (
	"cmp"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/lwbio/kit/authz"
	pb "github.com/lwbio/kit/authz/authzpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type Manifest struct {
	Catalog *pb.PermissionCatalog `json:"catalog"`
	Methods []authz.Method        `json:"methods"`
}

type Bundle struct {
	Services []*Manifest `json:"services"`
}

// Generate uses the same descriptors and effective options as the receiver.
func Generate(id string, file protoreflect.FileDescriptor, services ...protoreflect.ServiceDescriptor) (*Manifest, error) {
	if file == nil || !proto.HasExtension(file.Options(), pb.E_PermissionCatalog) {
		return nil, fmt.Errorf("missing permission_catalog for %s", id)
	}
	catalog := proto.GetExtension(file.Options(), pb.E_PermissionCatalog).(*pb.PermissionCatalog)
	c, err := authz.Compile(services...)
	if err != nil {
		return nil, err
	}
	m := &Manifest{proto.CloneOf(catalog), c.Methods()}
	if err = m.Validate(id); err != nil {
		return nil, err
	}
	return m, nil
}

var segment = regexp.MustCompile("^[a-z][a-z0-9_-]*$")
var methodName = regexp.MustCompile("^/[A-Za-z_][A-Za-z_0-9.]*/[A-Za-z_][A-Za-z_0-9]*$")

func label(s string) bool { return strings.TrimSpace(s) != "" && utf8.RuneCountInString(s) <= 128 }
func valid(code string) bool {
	return len(code) <= 192 && strings.Count(code, ".") >= 2 && authz.Valid(code)
}

type node interface {
	GetSortOrder() int32
	GetCode() string
}

func compare[T node](a, b T) int {
	if d := cmp.Compare(a.GetSortOrder(), b.GetSortOrder()); d != 0 {
		return d
	}
	return cmp.Compare(a.GetCode(), b.GetCode())
}

// Leaves visits direct and nested definitions. The path is relative to the service.
func (m *Manifest) Leaves(visit func([]*pb.PermissionGroup, *pb.PermissionDefinition)) {
	var walk func([]*pb.PermissionGroup, []*pb.PermissionGroup, []*pb.PermissionDefinition)
	walk = func(path, groups []*pb.PermissionGroup, defs []*pb.PermissionDefinition) {
		for _, p := range defs {
			visit(path, p)
		}
		for _, g := range groups {
			walk(append(slices.Clip(path), g), g.Groups, g.Permissions)
		}
	}
	walk(nil, m.Catalog.Groups, m.Catalog.Permissions)
}

// Validate normalizes sibling order without changing method permission order or versions.
func (m *Manifest) Validate(id string) error {
	if m == nil || !segment.MatchString(id) || m.Catalog.GetServiceId() != id || !label(m.Catalog.GetDisplayName()) || len(m.Methods) == 0 || utf8.RuneCountInString(m.Catalog.Description) > 512 {
		return fmt.Errorf("invalid catalog or methods for %q", id)
	}
	seen := map[string]bool{}
	var walk func(int, []*pb.PermissionGroup, []*pb.PermissionDefinition) error
	walk = func(depth int, groups []*pb.PermissionGroup, defs []*pb.PermissionDefinition) error {
		siblings := map[string]bool{}
		for _, g := range groups {
			if depth >= 4 || !segment.MatchString(g.GetCode()) || siblings[g.Code] || !label(g.DisplayName) || utf8.RuneCountInString(g.Description) > 512 {
				return fmt.Errorf("%s: invalid, duplicate or too deep group %q", id, g.GetCode())
			}
			siblings[g.Code] = true
			if err := walk(depth+1, g.Groups, g.Permissions); err != nil {
				return err
			}
		}
		for _, p := range defs {
			if !valid(p.GetCode()) || seen[p.Code] || !label(p.DisplayName) || strings.TrimSpace(p.Description) == "" || utf8.RuneCountInString(p.Description) > 512 || utf8.RuneCountInString(p.DeprecationMessage) > 512 || (!p.Deprecated && (p.DeprecationMessage != "" || len(p.ReplacementCodes) > 0)) {
				return fmt.Errorf("%s: invalid or duplicate permission %q", id, p.GetCode())
			}
			seen[p.Code] = true
			slices.Sort(p.ResourceScopes)
			for i, scope := range p.ResourceScopes {
				if !segment.MatchString(scope) || len(scope) > 64 || i > 0 && p.ResourceScopes[i-1] == scope {
					return fmt.Errorf("%s: invalid or duplicate resource scope %q", p.Code, scope)
				}
			}
			replacements := map[string]bool{}
			for _, r := range p.ReplacementCodes {
				if r == p.Code || !valid(r) || replacements[r] {
					return fmt.Errorf("%s: invalid replacement %q", p.Code, r)
				}
				replacements[r] = true
			}
		}
		slices.SortFunc(groups, compare[*pb.PermissionGroup])
		slices.SortFunc(defs, compare[*pb.PermissionDefinition])
		return nil
	}
	if err := walk(0, m.Catalog.Groups, m.Catalog.Permissions); err != nil {
		return err
	}
	methods := map[string]bool{}
	for _, rpc := range m.Methods {
		if methods[rpc.FullName] || !methodName.MatchString(rpc.FullName) || (!rpc.RequireUser && len(rpc.Permissions) > 0) || (rpc.Match != pb.Match_ALL && (rpc.Match != pb.Match_ANY || len(rpc.Permissions) == 0)) {
			return fmt.Errorf("%s: invalid method %q", id, rpc.FullName)
		}
		methods[rpc.FullName] = true
		refs := map[string]bool{}
		for _, code := range rpc.Permissions {
			if !valid(code) || refs[code] {
				return fmt.Errorf("%s: invalid reference %q", rpc.FullName, code)
			}
			refs[code] = true
		}
	}
	slices.SortFunc(m.Methods, func(a, b authz.Method) int { return cmp.Compare(a.FullName, b.FullName) })
	return nil
}

// Merge resolves references only after collecting every owner, including dynamic leaves.
func Merge(inputs map[string]*Manifest) (*Bundle, error) {
	if len(inputs) == 0 {
		return nil, fmt.Errorf("empty service inventory")
	}
	owners := map[string]string{}
	b := new(Bundle)
	for id, m := range inputs {
		if err := m.Validate(id); err != nil {
			return nil, err
		}
		var conflict error
		m.Leaves(func(_ []*pb.PermissionGroup, p *pb.PermissionDefinition) {
			if prev := owners[p.Code]; prev != "" {
				conflict = fmt.Errorf("%s owned by both %s and %s", p.Code, prev, id)
			}
			owners[p.Code] = id
		})
		if conflict != nil {
			return nil, conflict
		}
		b.Services = append(b.Services, m)
	}
	slices.SortFunc(b.Services, func(a, b *Manifest) int {
		if d := cmp.Compare(a.Catalog.SortOrder, b.Catalog.SortOrder); d != 0 {
			return d
		}
		return cmp.Compare(a.Catalog.ServiceId, b.Catalog.ServiceId)
	})
	for _, m := range b.Services {
		for _, rpc := range m.Methods {
			for _, code := range rpc.Permissions {
				if owners[code] == "" {
					return nil, fmt.Errorf("%s references missing permission %q", rpc.FullName, code)
				}
			}
		}
		var missing error
		m.Leaves(func(_ []*pb.PermissionGroup, p *pb.PermissionDefinition) {
			for _, r := range p.ReplacementCodes {
				if owners[r] == "" {
					missing = fmt.Errorf("%s references missing replacement %q", p.Code, r)
				}
			}
		})
		if missing != nil {
			return nil, missing
		}
	}
	return b, nil
}
