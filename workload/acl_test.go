package workload_test

import (
	"sync"
	"testing"

	"github.com/lwbio/kit/workload"
)

const (
	method  = "/identity.v2.UserService/ResolveUser"
	other   = "/identity.v2.UserService/GetUser"
	granted = "allow:\n  admin-bff:\n    - " + method
	empty   = "allow: {}"
)

func TestExactAndReload(t *testing.T) {
	methods := []string{method, other}
	a, err := workload.NewACL(methods, "v1", []byte(granted))
	if err != nil {
		t.Fatal(err)
	}
	check := func(caller, method, version string, want bool) {
		t.Helper()
		ok, v, err := a.Check(caller, method)
		if err != nil || ok != want || v != version {
			t.Fatalf("%s %s: %v %q %v", caller, method, ok, v, err)
		}
	}
	check("admin-bff", method, "v1", true)
	check("other", method, "v1", false)
	check("admin-bff", other, "v1", false)
	check("admin-bff", method+"/extra", "v1", false)
	for _, bad := range []string{"", "{}", "allow: null", "allow: {admin-bff: ['*']}", "allow: {admin-bff: [/bad.Service/Call]}", granted + "\nmode: user", granted + "\n    - " + method, granted + "\n---\nallow: {}"} {
		if _, err := workload.NewACL(methods, "bad", []byte(bad)); err == nil {
			t.Errorf("boot with %q", bad)
		}
		if err := a.Reload("bad", []byte(bad)); err == nil {
			t.Errorf("reloaded %q", bad)
		}
		check("admin-bff", method, "v1", true)
	}
	if err := a.Reload("v2", []byte(empty)); err != nil {
		t.Fatal(err)
	}
	check("admin-bff", method, "v2", false)
}

func TestSnapshotConsistency(t *testing.T) {
	a, err := workload.NewACL([]string{method}, "deny", []byte(empty))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 200 {
				ok, v, err := a.Check("admin-bff", method)
				if err != nil || ok != (v == "grant") {
					t.Errorf("mixed version %q, decision %v, err %v", v, ok, err)
					return
				}
			}
		})
	}
	for range 10 {
		if err := a.Reload("grant", []byte(granted)); err != nil {
			t.Fatal(err)
		}
		if err := a.Reload("deny", []byte(empty)); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
}
