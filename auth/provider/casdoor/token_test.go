package casdoor

import (
	"github.com/lwbio/kit/auth/provider"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRefreshAndRevoke(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.RawQuery != "" || r.FormValue("client_id") != "bff" || r.FormValue("client_secret") != "secret" {
			t.Error("wrong credentials or method")
		}
		switch r.URL.Path {
		case "/api/login/oauth/access_token":
			if r.FormValue("grant_type") == "refresh_token" {
				if r.FormValue("refresh_token") != "refresh" {
					t.Error("wrong refresh token")
				}
				io.WriteString(w, `{"access_token":"new","refresh_token":"rotated","expires_in":60}`)
				return
			}
			t.Error("unexpected grant")
		case "/api/login/oauth/revoke":
			if r.FormValue("token") != "rotated" || r.FormValue("token_type_hint") != "refresh_token" {
				t.Error("wrong revoke parameters")
			}
		default:
			t.Error("unexpected endpoint")
		}
	}))
	defer server.Close()
	if _, err := NewTokenClient(server.URL, "bff", "secret"); err != provider.ErrInvalid {
		t.Fatal("insecure endpoint accepted")
	}
	c, err := NewTokenClient(server.URL, "bff", "secret", WithLocalDevelopment())
	if err != nil {
		t.Fatal(err)
	}
	b, err := c.RefreshToken(t.Context(), "refresh")
	if err != nil || b.AccessToken != "new" {
		t.Fatal(err)
	}
	if err = c.RevokeToken(t.Context(), b.RefreshToken); err != nil {
		t.Fatal(err)
	}
}
