package auth_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/go-kratos/kratos/v3/middleware"
	kgrpc "github.com/go-kratos/kratos/v3/transport/grpc"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"github.com/lwbio/kit/auth"
	v1 "github.com/lwbio/kit/auth/api/v1"
	authjwt "github.com/lwbio/kit/auth/jwt"
	"github.com/lwbio/kit/auth/provider"
	"github.com/lwbio/kit/authz"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type customVerifier struct{}

func (customVerifier) VerifyService(_ context.Context, token string) (auth.Service, error) {
	switch token {
	case "caller", "denied", "offline":
		return auth.Service{ID: token}, nil
	case "empty":
		return auth.Service{}, nil
	case "down":
		return auth.Service{}, errors.New("verifier offline")
	default:
		return auth.Service{}, provider.ErrInvalid
	}
}

func machineTokens(t *testing.T) (auth.Option, map[string]string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: "test", Use: "sig", Algorithm: "RS256"}}})
	}))
	t.Cleanup(srv.Close)
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, (&jose.SignerOptions{}).WithHeader("kid", "test"))
	if err != nil {
		t.Fatal(err)
	}
	tokens := map[string]string{}
	for _, name := range []string{"caller", "denied", "offline", "expired", "unmapped"} {
		exp := time.Now().Add(time.Hour)
		if name == "expired" {
			exp = time.Now().Add(-time.Hour)
		}
		tokens[name], err = jwt.Signed(signer).Claims(jwt.Claims{
			Issuer: "issuer", Audience: jwt.Audience{"api"},
			Subject: "app-" + name, Expiry: jwt.NewNumericDate(exp),
		}).Claims(map[string]any{"kind": "machine"}).Serialize()
		if err != nil {
			t.Fatal(err)
		}
	}
	v, err := authjwt.NewServiceVerifier(authjwt.ServiceConfig{
		JWTConfig:    authjwt.JWTConfig{Issuer: "issuer", Audience: "api", JWKSURL: srv.URL},
		MachineClaim: "kind", MachineValue: "machine",
		Principals: map[string]string{"app-caller": "caller", "app-denied": "denied", "app-offline": "offline", "app-expired": "caller"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return auth.WithService(v), tokens
}

type httpProbe struct{ v1.SessionServiceHTTPServer }

func (httpProbe) Me(ctx context.Context, _ *v1.MeRequest) (*v1.MeReply, error) {
	s, _ := auth.ServiceFromContext(ctx)
	return &v1.MeReply{UserId: s.ID}, nil
}

func probeHTTP(a middleware.Middleware) *khttp.Server {
	srv := khttp.NewServer(khttp.Middleware(a))
	v1.RegisterSessionServiceHTTPServer(srv, httpProbe{})
	srv.Route("/").GET("/raw", func(c khttp.Context) error {
		khttp.SetOperation(c, v1.OperationSessionServiceMe)
		reply, err := c.Middleware(func(ctx context.Context, _ any) (any, error) { return httpProbe{}.Me(ctx, nil) })(c, nil)
		if err != nil {
			return err
		}
		return c.Result(200, reply)
	})
	return srv
}

type grpcProbe struct {
	pb.UnimplementedTestServiceServer
}

func checkCaller(ctx context.Context) error {
	s, ok := auth.ServiceFromContext(ctx)
	if !ok || s.ID != "caller" {
		return status.Error(codes.Internal, "wrong service")
	}
	return nil
}

func (grpcProbe) UnaryCall(ctx context.Context, _ *pb.SimpleRequest) (*pb.SimpleResponse, error) {
	return &pb.SimpleResponse{}, checkCaller(ctx)
}

func (grpcProbe) StreamingInputCall(s grpc.ClientStreamingServer[pb.StreamingInputCallRequest, pb.StreamingInputCallResponse]) error {
	if err := checkCaller(s.Context()); err != nil {
		return err
	}
	return s.SendAndClose(&pb.StreamingInputCallResponse{})
}

func (grpcProbe) StreamingOutputCall(_ *pb.StreamingOutputCallRequest, s grpc.ServerStreamingServer[pb.StreamingOutputCallResponse]) error {
	if err := checkCaller(s.Context()); err != nil {
		return err
	}
	return s.Send(&pb.StreamingOutputCallResponse{})
}

func probeGRPC(t *testing.T, a middleware.Middleware) pb.TestServiceClient {
	lis := bufconn.Listen(1 << 20)
	srv := kgrpc.NewServer(
		kgrpc.Endpoint(&url.URL{Scheme: "grpc", Host: "test"}),
		kgrpc.Middleware(a),
		kgrpc.StreamInterceptor(auth.Stream(a)),
	)
	pb.RegisterTestServiceServer(srv, grpcProbe{})
	go srv.Serve(lis)
	t.Cleanup(srv.Server.Stop)
	conn, err := grpc.NewClient("passthrough:///test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return pb.NewTestServiceClient(conn)
}

func TestServiceContract(t *testing.T) {
	for _, kind := range []string{"custom", "jwt"} {
		t.Run(kind, func(t *testing.T) {
			option := auth.WithService(customVerifier{})
			tokens := map[string]string{}
			if kind == "jwt" {
				option, tokens = machineTokens(t)
			}
			policy := authz.AuthorizerFunc(func(_ context.Context, r authz.DecisionRequest) (bool, error) {
				subject, op, action := r.Subject, r.Object, r.Action
				switch op {
				case v1.OperationSessionServiceMe, pb.TestService_UnaryCall_FullMethodName, pb.TestService_StreamingInputCall_FullMethodName, pb.TestService_StreamingOutputCall_FullMethodName:
				default:
					t.Errorf("unexpected operation %q", op)
				}
				if subject == "service:offline" {
					return false, errors.New("policy unavailable")
				}
				return subject == "service:caller" && action == "invoke", nil
			})
			a := middleware.Chain(auth.Server(option), authz.Server(authz.NewPolicy(authz.WithServiceEnforcer(policy))))
			h, g := probeHTTP(a), probeGRPC(t, a)
			for _, tc := range []struct {
				name string
				http int
				grpc codes.Code
			}{
				{"caller", 200, codes.OK},
				{"missing", 401, codes.Unauthenticated},
				{"invalid", 401, codes.Unauthenticated},
				{"expired", 401, codes.Unauthenticated},
				{"unmapped", 401, codes.Unauthenticated},
				{"empty", 401, codes.Unauthenticated},
				{"denied", 403, codes.PermissionDenied},
				{"offline", 503, codes.Unavailable},
				{"down", 503, codes.Unavailable},
			} {
				if kind == "jwt" && (tc.name == "down" || tc.name == "empty") {
					continue
				}
				t.Run(tc.name, func(t *testing.T) {
					token := tc.name
					if tokens[token] != "" {
						token = tokens[token]
					}
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					if token != "missing" {
						ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token, auth.ActorHeader, auth.UserActor("other").Encode())
					}
					for _, path := range []string{"/auth/me", "/raw"} {
						r := httptest.NewRequestWithContext(ctx, "GET", path, nil)
						r.Header.Set(auth.ActorHeader, auth.UserActor("other").Encode())
						if token != "missing" {
							r.Header.Set("Authorization", "Bearer "+token)
						}
						w := httptest.NewRecorder()
						h.ServeHTTP(w, r)
						if w.Code != tc.http {
							t.Errorf("%s got %d want %d", path, w.Code, tc.http)
						}
						if w.Code == 200 {
							var reply struct {
								ID string `json:"user_id"`
							}
							if json.Unmarshal(w.Body.Bytes(), &reply) != nil || reply.ID != "caller" {
								t.Errorf("unexpected identity %s", w.Body)
							}
						}
					}
					check := func(method string, err error) {
						if status.Code(err) != tc.grpc {
							t.Errorf("%s got %v want %v", method, err, tc.grpc)
						}
					}
					_, err := g.UnaryCall(ctx, &pb.SimpleRequest{})
					check("unary", err)
					in, err := g.StreamingInputCall(ctx)
					if err == nil {
						_, err = in.CloseAndRecv()
					}
					check("upload", err)
					out, err := g.StreamingOutputCall(ctx, &pb.StreamingOutputCallRequest{})
					if err == nil {
						_, err = out.Recv()
					}
					check("download", err)
				})
			}
		})
	}
}

type failingResolver struct{ err error }

func (r failingResolver) Resolve(context.Context, *http.Request) (*auth.Identity, error) {
	return nil, r.err
}
func TestResolverFailure(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code int
	}{
		{provider.ErrInvalid, 401}, {errors.New("private detail"), 503}, {v1.ErrorInvalidOrigin("private detail"), 403}, {v1.ErrorAccountDisabled("private detail"), 403},
	} {
		srv := probeHTTP(auth.Server(auth.WithSession(failingResolver{tc.err})))
		out := httptest.NewRecorder()
		srv.ServeHTTP(out, httptest.NewRequest("GET", "/raw", nil))
		if out.Code != tc.code || strings.Contains(out.Body.String(), "private detail") {
			t.Errorf("want %d got %d %s", tc.code, out.Code, out.Body)
		}
	}
}
