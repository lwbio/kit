// Package authexample shows how to initialize auth before building Kratos servers.
package authexample

import (
	"context"
	"crypto/tls"

	"github.com/go-kratos/kratos/v3"
	kgrpc "github.com/go-kratos/kratos/v3/transport/grpc"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"github.com/lwbio/kit/auth"
	authv1 "github.com/lwbio/kit/auth/api/v1"
	"github.com/lwbio/kit/auth/provider"
	"github.com/lwbio/kit/auth/provider/casdoor"
	"github.com/lwbio/kit/auth/session"
	"github.com/lwbio/kit/auth/session/memory"
	redisstore "github.com/lwbio/kit/auth/session/redis"
	"github.com/lwbio/kit/grpcclient"
	pb "github.com/lwbio/kit/internal/testpb"
	"github.com/redis/go-redis/v9"
)

// RunBFF protects the order fixture with a local RBAC snapshot. Replace
// the fixture import and the static snapshot with your own BFF and loader.
func RunBFF(ctx context.Context, addr string, tokens auth.JWTConfig, orders pb.OrderServiceServer) error {
	security, err := auth.New(ctx, auth.WithUserJWT(tokens),
		auth.WithPolicySource(func(context.Context) (auth.PolicySnapshot, error) {
			return auth.PolicySnapshot{
				Rules:  []auth.Rule{{Subject: "role:operator", Object: "order", Action: "create"}},
				Groups: [][2]string{{"user:10001", "role:operator"}},
			}, nil
		}),
	)
	if err != nil {
		return err
	}
	defer security.Close()
	server := kgrpc.NewServer(kgrpc.Address(addr), kgrpc.Middleware(security.User()))
	pb.RegisterOrderServiceServer(server, orders)
	return kratos.New(kratos.Context(ctx), kratos.Server(server)).Run()
}

// WebConfig belongs to the application. Load secrets from the deployment.
type WebConfig struct{ Issuer, ClientID, ClientSecret, Origin, PermissionID string }

// RunWeb uses the application's Redis client behind a TLS proxy.
func RunWeb(ctx context.Context, addr string, db *redis.Client, c WebConfig) error {
	p, err := casdoor.New(ctx, c.Issuer, c.ClientID, c.ClientSecret)
	if err != nil {
		return err
	}
	security, err := auth.New(ctx,
		auth.WithWebSession(p, redisstore.NewStore(db), session.WithOrigin(c.Origin), session.WithMaxSessions(5)),
		auth.WithEnforce(p.Enforcer(c.PermissionID)),
	)
	if err != nil {
		return err
	}
	defer security.Close()
	server := khttp.NewServer(khttp.Address(addr), khttp.Middleware(security.User()))
	authv1.RegisterAuthServiceHTTPServer(server, security.HTTPService())
	return kratos.New(kratos.Context(ctx), kratos.Server(server)).Run()
}

// NewLocalWeb accepts any provider with an account status implementation.
// The caller owns the returned Auth and must close it.
func NewLocalWeb(ctx context.Context, p provider.Authenticator, status provider.UserStatusProvider, check auth.Authorizer) (*auth.Auth, error) {
	return auth.New(ctx, auth.WithWebSession(p, memory.NewStore(), session.WithUserStatusProvider(status), session.WithLocalDevelopment()), auth.WithEnforce(check))
}

// RunInventory never relies on BFF method options. The caller mapping and
// machine-token claim must come from the trusted issuer configuration.
func RunInventory(ctx context.Context, addr string, tlsConfig *tls.Config, service auth.ServiceConfig, inventory pb.InventoryServiceServer) error {
	security, err := auth.New(ctx, auth.WithService(service),
		auth.WithPolicySource(func(context.Context) (auth.PolicySnapshot, error) {
			return auth.PolicySnapshot{Rules: []auth.Rule{{
				Subject: "service:orders", Object: "kit.testing.v1.InventoryService", Action: "invoke",
			}}}, nil
		}),
	)
	if err != nil {
		return err
	}
	defer security.Close()
	server := kgrpc.NewServer(kgrpc.Address(addr), kgrpc.TLSConfig(tlsConfig),
		kgrpc.Middleware(security.Service()), kgrpc.StreamInterceptor(security.StreamServerInterceptor()))
	pb.RegisterInventoryServiceServer(server, inventory)
	return kratos.New(kratos.Context(ctx), kratos.Server(server)).Run()
}

// InventoryCredentials maps a discovery name to the inventory API audience.
// Pass the source to auth.WithOutbound when constructing the caller.
func InventoryCredentials(tokenURL, clientID, secret string) *auth.ClientCredentials {
	return &auth.ClientCredentials{
		TokenURL: tokenURL, ClientID: clientID, ClientSecret: secret,
		Resources: map[string]string{"inventory-service": "https://inventory.example.test"},
	}
}

// InventoryClient uses the calling process's Auth configured with WithOutbound.
// Add the returned client to the application servers for graceful shutdown.
func InventoryClient(security *auth.Auth, endpoint string) (*grpcclient.Client, error) {
	return grpcclient.New(grpcclient.WithEndpoint(endpoint), grpcclient.WithServiceName("inventory-service"), grpcclient.WithAuth(security))
}
