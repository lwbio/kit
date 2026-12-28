// Command demo runs one of the two Kratos servers defined by docker-compose.yml.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/go-kratos/kratos/v3"
	kgrpc "github.com/go-kratos/kratos/v3/transport/grpc"
	"github.com/lwbio/kit/auth"
	demo "github.com/lwbio/kit/auth/examples/casdoor/api"
	"github.com/lwbio/kit/auth/jwt"
	"github.com/lwbio/kit/authz"
	"github.com/lwbio/kit/authz/casbin"
)

const (
	issuer        = "http://127.0.0.1:18100"
	origin        = "http://127.0.0.1:18101"
	clientID      = "demo-web"
	inventoryAddr = "127.0.0.1:18102"
	audience      = "https://inventory.example.test"
	certFile      = "/trust/tls.crt"
)

func main() {
	if len(os.Args) != 2 {
		log.Fatal("expected bff, inventory, check-bff or check-inventory")
	}
	if err := run(context.Background(), os.Args[1]); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, role string) error {
	switch role {
	case "bff":
		return runBFF(ctx)
	case "inventory":
		return runInventory(ctx)
	case "check-inventory":
		cfg, err := clientTLS()
		if err != nil {
			return err
		}
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", inventoryAddr, cfg)
		if err != nil {
			return err
		}
		return conn.Close()
	case "check-bff":
		resp, err := (&http.Client{Timeout: 2 * time.Second}).Get(origin + "/auth/me")
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			return fmt.Errorf("anonymous /auth/me returned %d", resp.StatusCode)
		}
		return nil
	default:
		return fmt.Errorf("unknown role %q", role)
	}
}

func clientTLS() (*tls.Config, error) {
	pem, err := os.ReadFile(certFile)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New("invalid inventory certificate")
	}
	return &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}, nil
}

type inventory struct {
	demo.UnimplementedInventoryServer
}

func (inventory) Lookup(ctx context.Context, _ *demo.StockRequest) (*demo.StockReply, error) {
	// The ACL checks the verified service. Actor is the original operation's audit identity.
	caller, _ := auth.ServiceFromContext(ctx)
	actor, _ := auth.ActorFromContext(ctx)
	log.Printf("Lookup caller=%q actor=%q", caller.ID, actor.String())
	return &demo.StockReply{Sku: "PUMP-042", Available: 16, Caller: caller.ID, ActorType: string(actor.Type),
		ActorId: actor.ID, ActorName: actor.Name, AppId: actor.AppID}, nil
}

func runInventory(ctx context.Context) error {
	cert, err := tls.LoadX509KeyPair(certFile, "/private/tls.key")
	if err != nil {
		return err
	}
	verifier, err := jwt.NewServiceVerifier(jwt.ServiceConfig{
		JWTConfig:    jwt.JWTConfig{Issuer: issuer, Audience: audience, JWKSURL: issuer + "/.well-known/jwks"},
		Principals:   map[string]string{"admin/demo-web": "storefront"},
		MachineClaim: "type", MachineValue: "application",
	})
	if err != nil {
		return err
	}
	engine, err := casbin.NewService(ctx, func(context.Context) (casbin.PolicySnapshot, error) {
		return casbin.PolicySnapshot{Rules: []casbin.Rule{{
			Subject: "service:storefront", Object: demo.Inventory_Lookup_FullMethodName, Action: "invoke",
		}}}, nil
	})
	if err != nil {
		return err
	}
	defer engine.Close()
	policy := authz.NewPolicy(authz.WithServices("example.auth.v1.Inventory"), authz.WithServiceEnforcer(engine))
	s := kgrpc.NewServer(kgrpc.Address(inventoryAddr),
		kgrpc.TLSConfig(&tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}),
		kgrpc.Middleware(auth.Server(auth.WithService(verifier)), authz.Server(policy)))
	demo.RegisterInventoryServer(s, inventory{})
	return kratos.New(kratos.Context(ctx), kratos.Name("inventory"), kratos.Server(s)).Run()
}
