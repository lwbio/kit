package auth_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http/httptest"
	"net/url"
	"testing"

	kgrpc "github.com/go-kratos/kratos/v3/transport/grpc"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"github.com/lwbio/kit/auth"
	"github.com/lwbio/kit/auth/delegation"
	"github.com/lwbio/kit/auth/provider"
	"github.com/lwbio/kit/authz"
	"github.com/lwbio/kit/grpcclient"
	pb "github.com/lwbio/kit/internal/testpb"
	"google.golang.org/grpc"
	interop "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/protobuf/types/known/emptypb"
)

type testExchange struct{}

func (testExchange) Token(_ context.Context, target string) (string, error) {
	if target != "orders" {
		return "", provider.ErrInvalid
	}
	return "machine", nil
}
func (testExchange) VerifyService(_ context.Context, token string) (auth.Service, error) {
	if token != "machine" {
		return auth.Service{}, provider.ErrInvalid
	}
	return auth.Service{ID: "bff", ClientID: "client"}, nil
}
func (testExchange) Delegate(_ context.Context, target, subject, machine string) (string, error) {
	if target != "orders" || subject != "incoming" || machine != "machine" {
		return "", provider.ErrInvalid
	}
	return "exchanged", nil
}
func (testExchange) Verify(_ context.Context, token string) (*auth.Principal, error) {
	p := &auth.Principal{Subject: "external", Organization: "external-tenant"}
	switch token {
	case "exchanged":
		p.Claims = map[string]any{"tokenType": "access-token", "act": map[string]any{"client_id": "client"}}
	case "incoming":
	default:
		return nil, provider.ErrInvalid
	}
	return p, nil
}

type rpcProbe struct {
	pb.UnimplementedDelegatedServiceServer
	interop.UnimplementedTestServiceServer
}

func (rpcProbe) Refund(ctx context.Context, _ *emptypb.Empty) (*emptypb.Empty, error) {
	a, _ := auth.AuthenticationFromContext(ctx)
	if a.Kind != auth.KindDelegated || a.User.UserID != "local" || a.User.TenantID != "local-tenant" || a.Actor.ID != "local" || a.Service.ID != "bff" {
		return nil, errors.New("wrong delegated identity")
	}
	return &emptypb.Empty{}, nil
}
func (rpcProbe) StreamingInputCall(s grpc.ClientStreamingServer[interop.StreamingInputCallRequest, interop.StreamingInputCallResponse]) error {
	a, _ := auth.AuthenticationFromContext(s.Context())
	if a.Kind != auth.KindService || a.Actor.ID != "local" || a.User.UserID != "" || a.Service.ID != "bff" {
		return errors.New("wrong stream identity")
	}
	return s.SendAndClose(&interop.StreamingInputCallResponse{})
}

func TestClientIdentityOverTLS(t *testing.T) {
	cert := httptest.NewTLSServer(nil)
	defer cert.Close()
	roots := x509.NewCertPool()
	roots.AddCert(cert.Certificate())
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	mapper := func(_ context.Context, p auth.Principal) (auth.Identity, error) {
		if p.Subject != "external" {
			return auth.Identity{}, provider.ErrInvalid
		}
		return auth.Identity{UserID: "local", TenantID: "local-tenant"}, nil
	}
	x := testExchange{}
	authenticate := auth.Server(auth.WithService(x), delegation.WithVerifier(x), auth.WithIdentityMapper(mapper))
	authorize := authz.Server(authz.NewPolicy(
		authz.WithServiceEnforcer(authz.AuthorizerFunc(func(_ context.Context, r authz.DecisionRequest) (bool, error) { return r.Subject == "service:bff", nil })),
		authz.WithUserEnforcer(authz.AuthorizerFunc(func(_ context.Context, r authz.DecisionRequest) (bool, error) { return r.Subject == "user:local", nil })),
	))
	srv := kgrpc.NewServer(kgrpc.Endpoint(&url.URL{Scheme: "grpc", Host: lis.Addr().String()}), kgrpc.TLSConfig(&tls.Config{Certificates: cert.TLS.Certificates}), kgrpc.Middleware(authenticate, authorize), kgrpc.StreamInterceptor(auth.Stream(authenticate, authorize)))
	pb.RegisterDelegatedServiceServer(srv, rpcProbe{})
	interop.RegisterTestServiceServer(srv, rpcProbe{})
	go srv.Serve(lis)
	defer srv.Server.Stop()
	client, err := grpcclient.New(grpcclient.WithEndpoint(lis.Addr().String()), grpcclient.WithTLSConfig(&tls.Config{RootCAs: roots}), grpcclient.WithServiceName("orders"), grpcclient.WithAuth(auth.Client(x, auth.WithDelegator(x))))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Stop(t.Context())
	bff := khttp.NewServer(khttp.Middleware(auth.Server(auth.WithBearer(x), auth.WithIdentityMapper(mapper))))
	bff.Route("/").GET("/call", func(c khttp.Context) error {
		_, err := c.Middleware(func(ctx context.Context, _ any) (any, error) {
			if _, err := pb.NewDelegatedServiceClient(client).Refund(ctx, &emptypb.Empty{}); err != nil {
				return nil, err
			}
			stream, err := interop.NewTestServiceClient(client).StreamingInputCall(ctx)
			if err != nil {
				return nil, err
			}
			return stream.CloseAndRecv()
		})(c, nil)
		return err
	})
	req := httptest.NewRequest("GET", "/call", nil)
	req.Header.Set("Authorization", "Bearer incoming")
	out := httptest.NewRecorder()
	bff.ServeHTTP(out, req)
	if out.Code != 200 {
		t.Fatalf("%d %s", out.Code, out.Body)
	}
}
