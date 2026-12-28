package main

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/go-kratos/kratos/v3"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"github.com/lwbio/kit/auth"
	demo "github.com/lwbio/kit/auth/examples/casdoor/api"
	"github.com/lwbio/kit/auth/provider/casdoor"
	"github.com/lwbio/kit/auth/session"
	redisstore "github.com/lwbio/kit/auth/store/redis"
	authweb "github.com/lwbio/kit/auth/web"
	"github.com/lwbio/kit/authz"
	authzv1 "github.com/lwbio/kit/authz/api/v1"
	za "github.com/lwbio/kit/authz/provider/casdoor"
	authzweb "github.com/lwbio/kit/authz/web"
	"github.com/lwbio/kit/grpcclient"
	"github.com/redis/go-redis/v9"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
)

const permissionID = "kit-demo/stock"

//go:embed index.html
var page []byte

type storefront struct{ inventory demo.InventoryClient }

func (s storefront) Read(ctx context.Context, req *demo.StockRequest) (*demo.StockReply, error) {
	return s.inventory.Lookup(ctx, req)
}

// PreviewWrite exercises a second user permission without modifying stock.
func (s storefront) PreviewWrite(ctx context.Context, req *demo.StockRequest) (*demo.StockReply, error) {
	return s.inventory.Lookup(ctx, req)
}

// The demo's token endpoint is HTTP on the shared container loopback only.
// Use kit/auth/oauth2.ClientCredentials with an HTTPS issuer outside this example.
type loopbackTokens struct{ source oauth2.TokenSource }

func (t loopbackTokens) Token(ctx context.Context, service string) (string, error) {
	if service != "inventory" {
		return "", errors.New("unexpected service")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	token, err := t.source.Token()
	if err != nil {
		return "", err
	}
	return token.AccessToken, nil
}

func runBFF(ctx context.Context) error {
	raw, err := os.ReadFile("/credentials/client")
	if err != nil {
		return err
	}
	secret := strings.TrimSpace(string(raw))
	p, err := casdoor.New(ctx, issuer, clientID, secret, casdoor.WithOrganization("kit-demo"), casdoor.WithLocalDevelopment())
	if err != nil {
		return err
	}
	if err := bindReader(ctx, secret); err != nil {
		return err
	}

	db := redis.NewClient(&redis.Options{Addr: "redis:6379"})
	defer db.Close()
	cfg := clientcredentials.Config{ClientID: clientID, ClientSecret: secret, TokenURL: issuer + "/api/login/oauth/access_token",
		AuthStyle: oauth2.AuthStyleInHeader, EndpointParams: url.Values{"resource": {audience}}}
	tokenCtx := context.WithValue(ctx, oauth2.HTTPClient, localClient)
	web, err := authweb.New(ctx, p, redisstore.NewStore(db), authweb.WithAppID(clientID), authweb.WithOrigin(origin), authweb.WithLocalDevelopment(), authweb.WithSessionOptions(session.WithStatusCheckInterval(5*time.Second), session.WithStatusMaxStaleness(15*time.Second)))
	if err != nil {
		return err
	}
	defer web.Close()
	enforcer, err := za.NewEnforcer(issuer, permissionID, clientID, secret, za.WithLocalDevelopment())
	if err != nil {
		return err
	}
	policy := authz.NewPolicy(authz.WithServices("example.auth.v1.Storefront"), authz.WithUserEnforcer(enforcer))
	tlsConfig, err := clientTLS()
	if err != nil {
		return err
	}
	conn, err := grpcclient.New(grpcclient.WithEndpoint(inventoryAddr), grpcclient.WithServiceName("inventory"),
		grpcclient.WithAuth(auth.Client(loopbackTokens{cfg.TokenSource(tokenCtx)})), grpcclient.WithTLSConfig(tlsConfig))
	if err != nil {
		return err
	}
	s := khttp.NewServer(khttp.Address(":18101"), khttp.Timeout(10*time.Second), khttp.Middleware(auth.Server(auth.WithSession(web)), authz.Server(policy)))
	web.Register(s)
	authzv1.RegisterAuthzServiceHTTPServer(s, authzweb.Service(authzweb.NewPermissions(policy, authzweb.WithCacheTTL(0))))
	demo.RegisterStorefrontHTTPServer(s, storefront{demo.NewInventoryClient(conn)})
	s.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(page)
	})
	return kratos.New(kratos.Context(ctx), kratos.Name("storefront"), kratos.Server(s, conn)).Run()
}

var localClient = &http.Client{Timeout: 6 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

// Casdoor assigns the user UUID during import. Replace only the seed placeholder
// so that a subsequent restart preserves permissions edited in the console.
func bindReader(ctx context.Context, secret string) error {
	call := func(op, id string, payload []byte) (json.RawMessage, error) {
		method := http.MethodGet
		if payload != nil {
			method = http.MethodPost
		}
		req, err := http.NewRequestWithContext(ctx, method, issuer+"/api/"+op+"?id="+url.QueryEscape(id), bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		req.SetBasicAuth(clientID, secret)
		req.Header.Set("Content-Type", "application/json")
		res, err := localClient.Do(req)
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()
		var reply struct {
			Status string
			Data   json.RawMessage
		}
		if res.StatusCode != 200 || json.NewDecoder(res.Body).Decode(&reply) != nil || reply.Status != "ok" {
			return nil, fmt.Errorf("Casdoor %s failed for %s (HTTP %d)", op, id, res.StatusCode)
		}
		return reply.Data, nil
	}
	raw, err := call("get-permission", permissionID, nil)
	if err != nil {
		return err
	}
	var rule map[string]json.RawMessage
	if json.Unmarshal(raw, &rule) != nil || rule == nil {
		return errors.New("missing demo permission")
	}
	var users []string
	if json.Unmarshal(rule["users"], &users) != nil {
		return errors.New("invalid demo permission users")
	}
	for i, subject := range users {
		if subject != "user:__READER_ID__" {
			continue
		}
		raw, err = call("get-user", "kit-demo/reader", nil)
		if err != nil {
			return err
		}
		var reader struct{ ID string }
		if json.Unmarshal(raw, &reader) != nil || reader.ID == "" {
			return errors.New("missing demo reader")
		}
		users[i] = "user:" + reader.ID
		rule["users"], err = json.Marshal(users)
		if err != nil {
			return err
		}
		body, err := json.Marshal(rule)
		if err != nil {
			return err
		}
		_, err = call("update-permission", permissionID, body)
		return err
	}
	return nil
}
