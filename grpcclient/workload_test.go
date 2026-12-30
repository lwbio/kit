package grpcclient_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/lwbio/kit/actor"
	"github.com/lwbio/kit/authz"
	"github.com/lwbio/kit/grpcclient"
	"github.com/lwbio/kit/workload"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	pb "google.golang.org/grpc/health/grpc_health_v1"
)

// An isolated pair of machines has no user service, authorization client or token.
func TestWorkloadConnection(t *testing.T) {
	dir := t.TempDir()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	write := func(name string, b []byte) string {
		path := dir + "/" + name
		check(os.WriteFile(path, b, 0600))
		return path
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	check(err)
	now := time.Now()
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	check(err)
	roots := write("ca", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	issue := func(id string, n int64) (string, string) {
		pub, private, err := ed25519.GenerateKey(rand.Reader)
		check(err)
		uri, err := url.Parse("spiffe://test/" + id)
		check(err)
		leaf := &x509.Certificate{SerialNumber: big.NewInt(n), NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, DNSNames: []string{id}, URIs: []*url.URL{uri}}
		raw, err := x509.CreateCertificate(rand.Reader, leaf, ca, pub, key)
		check(err)
		secret, err := x509.MarshalPKCS8PrivateKey(private)
		check(err)
		return write(id+".pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: raw})), write(id+".key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: secret}))
	}
	file := write("bindings", []byte("expires: 2099-01-01T00:00:00Z\nservices: {spiffe://test/receiver: receiver, spiffe://test/worker: worker}\n"))
	acl := write("acl", []byte("allow: {worker: ["+pb.Health_Check_FullMethodName+"]}"))
	config := func(id string, n int64, targets string) string {
		cert, secret := issue(id, n)
		return write(id+".yaml", fmt.Appendf(nil, "ca: %s\ncertificate: %s\nkey: %s\nworkloads: %s\nacl: %s\n%s", roots, cert, secret, file, acl, targets))
	}
	contract, err := authz.Compile(pb.File_grpc_health_v1_health_proto.Services().Get(0))
	check(err)
	receiver, stop, err := workload.New(t.Context(), "receiver", config("receiver", 2, ""), contract, nil)
	check(err)
	defer stop()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	seen := make(chan bool, 1)
	verify := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		a, ok := actor.FromContext(ctx)
		seen <- ok && a.ID == "worker" && workload.MustFromContext(ctx).ID == "worker"
		return next(ctx, req)
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(receiver.TLS)), grpc.ChainUnaryInterceptor(receiver.Server.Unary, verify))
	pb.RegisterHealthServer(server, health.NewServer())
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	worker, err := workload.Outbound("worker", config("worker", 3, "targets:\n  receiver:\n    address: "+listener.Addr().String()+"\n    servername: receiver\n"))
	check(err)
	policy := grpcclient.WithWorkload(worker, "receiver", contract, nil)
	for _, option := range []grpcclient.Option{grpcclient.WithInsecure(), grpcclient.WithEndpoint("other"), grpcclient.WithTLSConfig(new(tls.Config)), policy} {
		if _, err := grpcclient.New(option, policy); err == nil {
			t.Fatal("accepted conflicting client configuration")
		}
	}
	client, err := grpcclient.New(policy, grpcclient.WithTimeout(8*time.Second))
	check(err)
	defer func() { check(client.Stop(t.Context())) }()
	stopWorker, err := worker.Bind(t.Context(), contract, nil)
	check(err)
	defer stopWorker()
	if _, err := worker.Bind(t.Context(), contract, nil); err == nil {
		t.Fatal("allowed duplicate policy watcher")
	}
	_, err = pb.NewHealthClient(client).Check(t.Context(), &pb.HealthCheckRequest{})
	check(err)
	if !<-seen {
		t.Fatal("service identity lost")
	}
	check(receiver.Server.ACL.Reload("removed", []byte("allow: {}")))
	if _, err = pb.NewHealthClient(client).Check(t.Context(), &pb.HealthCheckRequest{}); err == nil {
		t.Fatal("revoked caller still accepted")
	}
}
