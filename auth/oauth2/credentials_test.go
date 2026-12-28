package oauth2

import "testing"

func TestUnknownAudience(t *testing.T) {
	c := ClientCredentials{TokenURL: "https://test/token", ClientID: "id", ClientSecret: "secret", Resources: map[string]string{}}
	if _, err := c.Token(t.Context(), "unmapped"); err == nil {
		t.Fatal("accepted unmapped service")
	}
}
