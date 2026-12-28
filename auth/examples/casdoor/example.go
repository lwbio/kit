// Package authexample demonstrates independent login, authentication and policy components.
package authexample

import (
	"context"
	"crypto/tls"

	"github.com/go-kratos/kratos/v3"
	kgrpc "github.com/go-kratos/kratos/v3/transport/grpc"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"github.com/lwbio/kit/auth"
	"github.com/lwbio/kit/auth/jwt"
	"github.com/lwbio/kit/auth/oauth2"
	"github.com/lwbio/kit/auth/provider"
	"github.com/lwbio/kit/auth/provider/casdoor"
	"github.com/lwbio/kit/auth/store/memory"
	redisstore "github.com/lwbio/kit/auth/store/redis"
	authweb "github.com/lwbio/kit/auth/web"
	"github.com/lwbio/kit/authz"
	authzv1 "github.com/lwbio/kit/authz/api/v1"
	"github.com/lwbio/kit/authz/casbin"
	za "github.com/lwbio/kit/authz/provider/casdoor"
	authzweb "github.com/lwbio/kit/authz/web"
	"github.com/lwbio/kit/grpcclient"
	pb "github.com/lwbio/kit/internal/testpb"
	"github.com/redis/go-redis/v9"
)

// RunBFF protects the order fixture with a local RBAC snapshot. Replace
// the fixture import and the static snapshot with your own BFF and loader.
func RunBFF(ctx context.Context, addr string, tokens jwt.JWTConfig, orders pb.OrderServiceServer) error {
	verifier, err := jwt.NewVerifier(tokens)
	if err != nil {
		return err
	}
	engine, err := casbin.NewUser(ctx, func(context.Context) (casbin.PolicySnapshot, error) {
		return casbin.PolicySnapshot{
			Rules:  []casbin.Rule{{Subject: "role:operator", Object: "order", Action: "create"}},
			Groups: [][2]string{{"user:10001", "role:operator"}},
		}, nil
	})
	if err != nil {
		return err
	}
	defer engine.Close()
	server := kgrpc.NewServer(kgrpc.Address(addr), kgrpc.Middleware(auth.Server(auth.WithBearer(verifier)), authz.Server(authz.NewPolicy(authz.WithUserEnforcer(engine)))))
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
	web, err := authweb.New(ctx, p, redisstore.NewStore(db), authweb.WithAppID(c.ClientID), authweb.WithOrigin(c.Origin))
	if err != nil {
		return err
	}
	defer web.Close()
	enforcer, err := za.NewEnforcer(c.Issuer, c.PermissionID, c.ClientID, c.ClientSecret)
	if err != nil {
		return err
	}
	policy := authz.NewPolicy(authz.WithUserEnforcer(enforcer))
	server := khttp.NewServer(khttp.Address(addr), khttp.Middleware(auth.Server(auth.WithSession(web)), authz.Server(policy)))
	web.Register(server)
	authzv1.RegisterAuthzServiceHTTPServer(server, authzweb.Service(authzweb.NewPermissions(policy)))
	return kratos.New(kratos.Context(ctx), kratos.Server(server)).Run()
}

// NewLocalWeb accepts any provider with an account status implementation.
// The caller owns the returned Web and must close it.
func NewLocalWeb(ctx context.Context, p provider.Authenticator, status provider.UserStatusProvider) (*authweb.Web, error) {
	return authweb.New(ctx, p, memory.NewStore(), authweb.WithAppID(p.ClientID()), authweb.WithUserStatusProvider(status), authweb.WithLocalDevelopment())
}

// RunInventory never relies on BFF method options. The caller mapping and
// machine-token claim must come from the trusted issuer configuration.
func RunInventory(ctx context.Context, addr string, tlsConfig *tls.Config, service jwt.ServiceConfig, inventory pb.InventoryServiceServer) error {
	verifier, err := jwt.NewServiceVerifier(service)
	if err != nil {
		return err
	}
	engine, err := casbin.NewService(ctx, func(context.Context) (casbin.PolicySnapshot, error) {
		return casbin.PolicySnapshot{Rules: []casbin.Rule{{
			Subject: "service:orders", Object: "kit.testing.v1.InventoryService", Action: "invoke",
		}}}, nil
	})
	if err != nil {
		return err
	}
	defer engine.Close()
	authentication := auth.Server(auth.WithService(verifier))
	authorization := authz.Server(authz.NewPolicy(authz.WithServiceEnforcer(engine)))
	server := kgrpc.NewServer(kgrpc.Address(addr), kgrpc.TLSConfig(tlsConfig),
		kgrpc.Middleware(authentication, authorization), kgrpc.StreamInterceptor(auth.Stream(authentication, authorization)))
	pb.RegisterInventoryServiceServer(server, inventory)
	return kratos.New(kratos.Context(ctx), kratos.Server(server)).Run()
}

// InventoryCredentials maps a discovery name to the inventory API audience.
// Pass the source to auth.Client when constructing the caller.
func InventoryCredentials(tokenURL, clientID, secret string) *oauth2.ClientCredentials {
	return &oauth2.ClientCredentials{
		TokenURL: tokenURL, ClientID: clientID, ClientSecret: secret,
		Resources: map[string]string{"inventory-service": "https://inventory.example.test"},
	}
}

// InventoryClient uses the caller's outgoing token source.
// Add the returned client to the application servers for graceful shutdown.
func InventoryClient(source auth.ServiceTokenSource, endpoint string) (*grpcclient.Client, error) {
	return grpcclient.New(grpcclient.WithEndpoint(endpoint), grpcclient.WithServiceName("inventory-service"), grpcclient.WithAuth(auth.Client(source)))
}
