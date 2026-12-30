package workload

import (
	"os"
	"testing"

	"google.golang.org/grpc/metadata"
)

func TestRejectMixedCredentials(t *testing.T) {
	const token = "x-user-authorization"
	const binding = "x-user-binding-bin"
	for _, md := range []metadata.MD{nil, metadata.Pairs(token, "Bearer one", token, "Bearer two"), metadata.Pairs(token, "Bearer one", binding, "a", binding, "b"), metadata.Pairs(token, "Bearer ok", "authorization", "Bearer service"), metadata.Pairs(token, "Bearer ok", "x-actor", "user"), metadata.Pairs(token, "Bearer ok", binding, "")} {
		if _, err := readCredential(md, true); err == nil {
			t.Fatal("accepted missing, mixed or duplicate headers")
		}
	}
}

func TestRevocationPolicy(t *testing.T) {
	file := t.TempDir() + "/policy"
	var w Workloads
	load := func(v string) error {
		if err := os.WriteFile(file, []byte("expires: 2099-01-01T00:00:00Z\nservices: {}\nrevoked: ['"+v+"']"), 0600); err != nil {
			t.Fatal(err)
		}
		return w.Reload(file)
	}
	if load("000A") != nil || w.policy.Revoked[0] != "a" {
		t.Fatal("normalization failed")
	}
	for _, bad := range []string{"", "0xA", "a:0", " 1", "z"} {
		if load(bad) == nil || w.policy.Revoked[0] != "a" {
			t.Fatal("invalid replacement accepted", bad)
		}
	}
}
