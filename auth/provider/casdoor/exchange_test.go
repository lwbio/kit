package casdoor

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
)

func TestDelegateScopeAndReuse(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.FormValue("audience") != "urn:lwbio:weixin" || r.FormValue("grant_type") != "urn:ietf:params:oauth:grant-type:token-exchange" || r.FormValue("subject_token") == "" || r.FormValue("actor_token") == "" || r.FormValue("expires_in") != "60" {
			t.Error("incorrect token exchange request")
		}
		fmt.Fprintf(w, `{"access_token":"scoped-%d","expires_in":60}`, calls.Add(1))
	}))
	defer srv.Close()
	c, e := NewTokenClient(srv.URL, "client", "secret", WithLocalDevelopment())
	if e != nil {
		t.Fatal(e)
	}
	d := &Delegator{Client: c, Targets: map[string]string{"weixin": "urn:lwbio:weixin"}}
	if _, e = d.Delegate(t.Context(), "unknown", "a", "svc"); e == nil {
		t.Fatal("unconfigured target")
	}
	var group sync.WaitGroup
	for range 16 {
		group.Go(func() {
			if v, e := d.Delegate(t.Context(), "weixin", "a", "svc"); e != nil || v != "scoped-1" {
				t.Error(v, e)
			}
		})
	}
	group.Wait()
	for _, pair := range [][2]string{{"b", "svc"}, {"a", "other"}} {
		if _, e = d.Delegate(t.Context(), "weixin", pair[0], pair[1]); e != nil {
			t.Fatal(e)
		}
	}
	if calls.Load() != 3 {
		t.Fatal("incorrect cache partition", calls.Load())
	}
}
