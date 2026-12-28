package jwt

import "testing"

func TestServiceConfig(t *testing.T) {
	c := ServiceConfig{JWTConfig: JWTConfig{Issuer: "test", Audience: "a", JWKSURL: "https://test/jwks"}, MachineClaim: "type", MachineValue: "app", IDClaim: "name"}
	if _, err := NewServiceVerifier(c); err != nil {
		t.Fatal(err)
	}
	c.Principals = map[string]string{"a": "b"}
	if _, err := NewServiceVerifier(c); err == nil {
		t.Fatal("ambiguous identity mapping")
	}
}
