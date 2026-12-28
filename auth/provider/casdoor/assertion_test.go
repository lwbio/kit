package casdoor

import (
	"crypto/rand"
	"crypto/rsa"
	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestJWTBearer(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, err := jwt.ParseSigned(r.FormValue("assertion"), []jose.SignatureAlgorithm{jose.RS256})
		if err != nil {
			t.Error(err)
			return
		}
		var claims jwt.Claims
		if err = token.Claims(&key.PublicKey, &claims); err != nil || claims.Subject != "reader-id" || claims.Issuer != "demo" || !claims.Audience.Contains("http://"+r.Host+r.URL.Path) || claims.Expiry == nil || claims.ID == "" {
			t.Error("invalid claims")
		}
		io.WriteString(w, `{"access_token":"access","refresh_token":"refresh","expires_in":60}`)
	}))
	defer srv.Close()
	c, err := NewTokenClient(srv.URL, "demo", "secret", WithLocalDevelopment())
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := c.JWTBearer(t.Context(), "reader-id", key)
	if err != nil || tokens.AccessToken != "access" {
		t.Fatal(err)
	}
}
