package workload

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net/url"
	"testing"
	"time"

	"github.com/lwbio/kit/authz"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

func TestMachineReceiver(t *testing.T) {
	c, err := authz.Compile(health.File_grpc_health_v1_health_proto.Services().Get(0))
	if err != nil {
		t.Fatal(err)
	}
	const method = health.Health_Check_FullMethodName
	acl, err := NewACL([]string{method}, "v1", []byte("allow: {worker: ["+method+"]}"))
	if err != nil {
		t.Fatal(err)
	}
	uri, _ := url.Parse("spiffe://local/worker")
	cert := &x509.Certificate{URIs: []*url.URL{uri}, SerialNumber: big.NewInt(10), NotAfter: time.Now().Add(time.Hour)}
	info := credentials.TLSInfo{CommonAuthInfo: credentials.CommonAuthInfo{SecurityLevel: credentials.PrivacyAndIntegrity}, State: tls.ConnectionState{HandshakeComplete: true, VerifiedChains: [][]*x509.Certificate{{cert}}, PeerCertificates: []*x509.Certificate{cert}}}
	ctx := peer.NewContext(t.Context(), &peer.Peer{AuthInfo: info})
	w := &Workloads{policy: WorkloadPolicy{Services: map[string]string{uri.String(): "worker"}, Expires: cert.NotAfter}}
	s := Server{Contract: c, ACL: acl, Workloads: w}
	check := func(ctx context.Context, allow bool) {
		t.Helper()
		called := false
		_, err := s.Unary(ctx, nil, &grpc.UnaryServerInfo{FullMethod: method}, func(ctx context.Context, _ any) (any, error) {
			m, valid := MethodFromContext(ctx)
			if !valid || m.FullName != method || m.RequireUser {
				t.Fatal("missing machine invocation")
			}
			caller, ok := FromContext(ctx)
			if !ok || caller.ID != "worker" {
				t.Fatal("lost peer identity")
			}
			called = true
			return nil, nil
		})
		if called != allow || (err == nil) != allow {
			t.Fatal(allow, err)
		}
	}
	check(ctx, true)
	outgoing := credentials.NewContextWithRequestInfo(t.Context(), credentials.RequestInfo{Method: method, AuthInfo: info})
	creds := targetCredentials{workloads: w, target: "worker", contract: c}
	if _, err = creds.GetRequestMetadata(outgoing); err != nil {
		t.Fatal(err)
	}
	creds.target = "other"
	if _, err = creds.GetRequestMetadata(outgoing); err == nil {
		t.Fatal("accepted a different target")
	}
	creds.target = "worker"
	check(t.Context(), false)
	for _, h := range []string{"authorization", "x-user-authorization", "x-user-binding-bin", "cookie"} {
		check(metadata.NewIncomingContext(ctx, metadata.Pairs(h, "forged")), false)
	}
	w.policy.Revoked = []string{"a"}
	if _, err = creds.GetRequestMetadata(outgoing); err == nil {
		t.Fatal("pooled connection kept revoked target")
	}
	check(ctx, false)
	w.policy.Revoked = nil
	if err = acl.Reload("v2", []byte("allow: {}")); err != nil {
		t.Fatal(err)
	}
	check(ctx, false)
}

func TestIncompleteHandshakeCannotIssueCredentials(t *testing.T) {
	uri, _ := url.Parse("spiffe://local/worker")
	leaf := &x509.Certificate{URIs: []*url.URL{uri}, SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour)}
	w := &Workloads{policy: WorkloadPolicy{Services: map[string]string{uri.String(): "worker"}, Expires: leaf.NotAfter}}
	state := tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{leaf}}, PeerCertificates: []*x509.Certificate{leaf}}
	if _, _, err := w.verifyChain(state); err != nil {
		t.Fatal(err)
	}
	if _, _, err := w.Verify(state); err == nil {
		t.Fatal("accepted unfinished TLS channel")
	}
}

func TestMethodContext(t *testing.T) {
	id := identity{expiry: time.Now().Add(time.Minute)}
	ctx := func() context.Context { return context.WithValue(t.Context(), callerKey{}, id) }
	if _, ok := MethodFromContext(ctx()); ok {
		t.Fatal("peer alone has no method")
	}
	id.method = authz.Method{FullName: "/test.Service/Get", Permissions: []string{"test.book.read"}}
	c := ctx()
	m, ok := MethodFromContext(c)
	if !ok {
		t.Fatal("missing method")
	}
	m.Permissions[0] = "other"
	if got, _ := MethodFromContext(c); got.Permissions[0] != "test.book.read" {
		t.Fatal("mutable permissions")
	}
	id.expiry = time.Now().Add(-time.Minute)
	if _, ok := MethodFromContext(ctx()); ok {
		t.Fatal("expired method")
	}
}
