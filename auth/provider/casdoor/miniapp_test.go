package casdoor

import (
	"github.com/lwbio/kit/auth/provider"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestMiniappExchange(t *testing.T) {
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
			if r.FormValue("tag") != "wechat_miniprogram" || r.FormValue("phone_required") != "true" {
				t.Error("missing policy")
			}
			if r.FormValue("phone_code") == "" {
				w.WriteHeader(400)
				io.WriteString(w, `{"error":"phone_required"}`)
				return
			}
			io.WriteString(w, `{"accessToken":"one","refreshToken":"refresh","expiresIn":60,"code":"private"}`)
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
	if _, err = c.LoginMiniapp(t.Context(), "code", "", true); err != ErrPhoneRequired {
		t.Fatal(err)
	}
	a, err := c.LoginMiniapp(t.Context(), "new", "phone", true)
	if err != nil || a.AccessToken != "one" {
		t.Fatal(err)
	}
	b, err := c.RefreshToken(t.Context(), a.RefreshToken)
	if err != nil || b.AccessToken != "new" {
		t.Fatal(err)
	}
	if err = c.RevokeToken(t.Context(), b.RefreshToken); err != nil {
		t.Fatal(err)
	}
}
