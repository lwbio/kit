package filtering

import (
	"testing"

	"google.golang.org/protobuf/proto"
)

func TestComposeExpressions(t *testing.T) {
	scope := Eq("tenant", Int(7))
	if And(nil, nil) != nil || Or(nil, nil) != nil || And(nil, scope) != scope || Or(scope, nil) != scope {
		t.Fatal("empty expression not skipped")
	}
	client := Or(Eq("title", String("tenant")), Eq("title", String("y")))
	before := proto.CloneOf(client)
	f := RenameFields(And(client, scope), map[string]string{"tenant": "project_id"})
	p, err := Compile(f, map[string]string{"title": "string", "project_id": "int"})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{7, 8} {
		ok := p.Matches(func(name string) any {
			if name == "title" {
				return "tenant"
			}
			return id
		})
		if ok != (id == 7) {
			t.Errorf("project %d matched=%t", id, ok)
		}
	}
	if !proto.Equal(client, before) {
		t.Fatal("client filter modified")
	}
}
