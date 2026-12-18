package casdoor

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/lwbio/kit/auth/provider"
)

func TestIntrospection(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, secret, ok := r.BasicAuth()
		if !ok || id != "storage" || secret != "test" || r.PostFormValue("token") != "jwt" || r.PostFormValue("token_type_hint") != "access_token" || r.URL.RawQuery != "" {
			t.Error("invalid introspection request")
		}
		switch calls.Add(1) {
		case 1:
			io.WriteString(w, `{"active":true}`)
		case 2:
			io.WriteString(w, `{"active":false}`)
		case 3:
			io.WriteString(w, "{}")
		default:
			w.WriteHeader(401)
		}
	}))
	defer s.Close()
	check := introspector(s.Client(), s.URL, "storage", "test")
	for _, want := range []error{nil, provider.ErrInvalid, provider.ErrUnavailable, provider.ErrUnavailable} {
		if got := check(t.Context(), "jwt"); got != want {
			t.Fatalf("got %v want %v", got, want)
		}
	}
}
