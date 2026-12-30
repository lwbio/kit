package contract

import (
	"testing"

	"github.com/lwbio/kit/authz"
	pb "github.com/lwbio/kit/authz/authzpb"
)

func sample(id string) *Manifest {
	p := &pb.PermissionDefinition{Code: id + ".item.read", DisplayName: "Read", Description: "Read items"}
	return &Manifest{Catalog: &pb.PermissionCatalog{ServiceId: id, DisplayName: id, Groups: []*pb.PermissionGroup{{Code: "items", DisplayName: "Items", Permissions: []*pb.PermissionDefinition{p}}}}, Methods: []authz.Method{{FullName: "/sample.Items/Get", RequireUser: true, Permissions: []string{p.Code}}}}
}
func TestMerge(t *testing.T) {
	a, b := sample("a"), sample("b")
	b.Methods[0].Permissions = []string{"a.item.read"}
	a.Catalog.Permissions = []*pb.PermissionDefinition{{Code: "a.item.old", DisplayName: "Old", Description: "Legacy", Deprecated: true, ReplacementCodes: []string{"b.item.read"}}}
	inputs := map[string]*Manifest{"a": a, "b": b}
	s, err := Merge(inputs)
	if err != nil || s.Services[0] != a {
		t.Fatal(s, err)
	}
	if _, err = Merge(map[string]*Manifest{"a": a}); err == nil {
		t.Fatal("missing replacement")
	}
	if _, err = Merge(map[string]*Manifest{"b": b}); err == nil {
		t.Fatal("missing reference")
	}
	b.Catalog.Groups[0].Permissions[0].Code = "a.item.read"
	a.Catalog.Permissions = nil
	if _, err = Merge(inputs); err == nil {
		t.Fatal("duplicate owner")
	}
}
func TestTree(t *testing.T) {
	m := sample("a")
	g := m.Catalog.Groups[0]
	m.Catalog.Groups = append(m.Catalog.Groups, g)
	if m.Validate("a") == nil {
		t.Fatal("duplicate sibling")
	}
	m.Catalog.Groups = m.Catalog.Groups[:1]
	for range 3 {
		g.Groups = []*pb.PermissionGroup{{Code: "items", DisplayName: "Nested"}}
		g = g.Groups[0]
	}
	if err := m.Validate("a"); err != nil {
		t.Fatal(err)
	}
	g.Groups = []*pb.PermissionGroup{{Code: "deep", DisplayName: "Too deep"}}
	if m.Validate("a") == nil {
		t.Fatal("depth")
	}
}

func TestValidation(t *testing.T) {
	for name, change := range map[string]func(*Manifest){
		"blank display":            func(m *Manifest) { m.Catalog.DisplayName = "  " },
		"wrong identity":           func(m *Manifest) { m.Catalog.ServiceId = "other" },
		"duplicate leaf":           func(m *Manifest) { m.Catalog.Permissions = m.Catalog.Groups[0].Permissions },
		"missing description":      func(m *Manifest) { m.Catalog.Groups[0].Permissions[0].Description = "" },
		"group used as permission": func(m *Manifest) { m.Methods[0].Permissions = []string{"items"} },
		"conflicting method":       func(m *Manifest) { m.Methods[0].RequireUser = false },
		"duplicate method":         func(m *Manifest) { m.Methods = append(m.Methods, m.Methods[0]) },
		"unknown leaf":             func(m *Manifest) { m.Methods[0].Permissions = []string{"a.item.unknown"} },
	} {
		t.Run(name, func(t *testing.T) {
			m := sample("a")
			change(m)
			if _, err := Merge(map[string]*Manifest{"a": m}); err == nil {
				t.Fatal("invalid manifest accepted")
			}
		})
	}
}

func TestOrderAndMethodVersion(t *testing.T) {
	m := sample("a")
	m.Catalog.Permissions = []*pb.PermissionDefinition{
		{Code: "a.item.z", DisplayName: "Z", Description: "last"},
		{Code: "a.item.a", DisplayName: "A", Description: "second"},
		{Code: "a.item.b", DisplayName: "B", Description: "first", SortOrder: -1},
	}
	m.Methods[0].Permissions = []string{"a.item.z", "a.item.a"}
	version := m.Methods[0].Version()
	if err := m.Validate("a"); err != nil {
		t.Fatal(err)
	}
	if m.Methods[0].Version() != version || m.Catalog.Permissions[0].Code != "a.item.b" || m.Catalog.Permissions[1].Code != "a.item.a" {
		t.Fatal("ordering changed RPC or ignored sort_order")
	}
}

func TestResourceScopes(t *testing.T) {
	m := sample("books")
	p := m.Catalog.Groups[0].Permissions[0]
	for _, scopes := range [][]string{{""}, {"*"}, {"book", "book"}, {"Book"}, {"org.tree"}} {
		p.ResourceScopes = scopes
		if m.Validate("books") == nil {
			t.Fatalf("invalid scopes %q", scopes)
		}
	}
	p.ResourceScopes = []string{"organization_tree", "book"}
	if err := m.Validate("books"); err != nil || p.ResourceScopes[0] != "book" {
		t.Fatal(p.ResourceScopes, err)
	}
}
