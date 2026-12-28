package casdoor

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestServicePolicies(t *testing.T) {
	const row = `{"Ptype":"p","V0":"mail-service","V1":"storage-service","V2":"invoke"}`
	for _, tc := range []struct {
		body string
		want int
	}{
		{`{"status":"ok","data":[` + row + `,{"Ptype":"p","V0":"mail-service","V1":"audit-service","V2":"invoke"}]}`, 1},
		{`{"status":"ok","data":[]}`, 0},
		{`{"status":"ok","data":null}`, -1},
		{`{"status":"error","data":[]}`, -1},
		{`{"status":"ok","data":[` + row + `,{"Ptype":"p","V0":"x","V1":"y","V2":"read"}]}`, -1},
	} {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id, secret, ok := r.BasicAuth()
			if !ok || id != "reader" || secret != "secret" || r.Method != "GET" || r.URL.Path != "/api/get-policies" || r.URL.Query().Get("id") != "service-policy/service-acl" {
				t.Error("invalid reader request")
			}
			io.WriteString(w, tc.body)
		}))
		prev := client
		client = srv.Client()
		cfg := ServicePolicyConfig{Target: "storage-service", ClientID: "reader", ClientSecret: "secret", EnforcerID: "service-policy/service-acl", PolicyURL: srv.URL + "/api/get-policies"}
		source, err := ServicePolicies(cfg)
		if err != nil {
			t.Fatal(err)
		}
		got, err := source(t.Context())
		client = prev
		srv.Close()
		if (err != nil) != (tc.want < 0) || err == nil && len(got.Rules) != tc.want {
			t.Fatalf("body %s: %v %v", tc.body, got, err)
		}
		if tc.want > 0 && got.Rules[0].Subject != "service:mail-service" {
			t.Fatal(got)
		}
		cfg.PolicyURL = "http://example.org/api/get-policies"
		if _, err = ServicePolicies(cfg); err == nil {
			t.Fatal("accepted plaintext policy endpoint")
		}
	}
}
