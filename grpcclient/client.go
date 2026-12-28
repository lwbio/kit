// Package grpcclient shares one gRPC connection between generated clients and
// transactional unary calls staged through an optional outbox.
package grpcclient

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/registry"
	"github.com/go-kratos/kratos/v3/transport"
	kgrpc "github.com/go-kratos/kratos/v3/transport/grpc"
	"github.com/lwbio/kit/internal/actorheader"
	"github.com/lwbio/kit/internal/rpcidentity"
	"github.com/lwbio/kit/outbox"
	"github.com/lwbio/kit/transaction"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

var (
	ErrNoConnection   = errors.New("grpcclient: connection not configured")
	ErrOutboxDisabled = errors.New("grpcclient: outbox disabled")
	ErrClosed         = errors.New("grpcclient: client stopped")
)

// AuthProvider separates transport credentials from durable audit metadata.
type AuthProvider interface {
	Credentials(audience string) (credentials.PerRPCCredentials, error)
	ActorMetadata(context.Context) string
}

// TaskAuthorizer binds a task reference to one service, method and canonical payload.
// Register validates the initiating user. Authorize rechecks the grant and
// returns a context with fresh credentials for a single delivery attempt.
type TaskAuthorizer interface {
	Register(context.Context, string, string, [32]byte) error
	Authorize(context.Context, string, string, [32]byte) (context.Context, error)
}

// WithTaskAuthorizer enables deferred user requests on explicitly enabled methods.
func WithTaskAuthorizer(a TaskAuthorizer) Option {
	return func(c *config) error {
		if a == nil || c.tasks != nil {
			return errors.New("grpcclient: expected one task authorizer")
		}
		c.tasks = a
		return nil
	}
}

type config struct {
	tasks                              TaskAuthorizer
	policy                             OutboxPolicy
	auth                               AuthProvider
	serviceName, endpoint, destination string
	discovery                          registry.Discovery
	conn                               *grpc.ClientConn
	insecure                           bool
	tls                                *tls.Config
	credentials                        credentials.PerRPCCredentials
	dial                               []grpc.DialOption
	direct, delivery                   []middleware.Middleware
	timeout                            time.Duration
	database                           transaction.Database
	outbox                             outbox.Config
	forward                            []string
	classify                           ErrorClassifier
}
type Option func(*config) error

// WithServiceName supplies the discovery name and the default outbox destination.
// Direct connections and write-only clients can omit it.
func WithServiceName(name string) Option {
	return func(c *config) error { c.serviceName = strings.TrimSpace(name); return nil }
}

func WithEndpoint(endpoint string) Option {
	return func(c *config) error { c.endpoint = strings.TrimSpace(endpoint); return nil }
}
func WithDiscovery(d registry.Discovery) Option {
	return func(c *config) error { c.discovery = d; return nil }
}

// WithConn borrows an existing connection, including its interceptors and retry policy.
func WithConn(conn *grpc.ClientConn) Option {
	return func(c *config) error { c.conn = conn; return nil }
}
func WithDestinationName(name string) Option {
	return func(c *config) error { c.destination = name; return nil }
}
func WithTimeout(timeout time.Duration) Option {
	return func(c *config) error { c.timeout = timeout; return nil }
}
func WithInsecure() Option { return func(c *config) error { c.insecure = true; return nil } }
func WithTLSConfig(cfg *tls.Config) Option {
	return func(c *config) error {
		if cfg == nil {
			return errors.New("grpcclient: nil TLS config")
		}
		c.tls = cfg.Clone()
		return nil
	}
}

// WithAuth uses the service name as the target audience. The attached
// credentials require TLS on both unary and streaming calls.
func WithAuth(provider AuthProvider) Option {
	return func(c *config) error {
		if provider == nil || c.auth != nil {
			return errors.New("grpcclient: expected one auth provider")
		}
		c.auth = provider
		return nil
	}
}

func WithPerRPCCredentials(creds credentials.PerRPCCredentials) Option {
	return func(c *config) error { c.credentials = creds; return nil }
}
func WithDialOptions(opts ...grpc.DialOption) Option {
	return func(c *config) error { c.dial = append(c.dial, opts...); return nil }
}
func WithMiddleware(ms ...middleware.Middleware) Option {
	return func(c *config) error { c.direct = append(c.direct, ms...); return nil }
}

// WithDeliveryMiddleware receives the serialized request as []byte.
func WithDeliveryMiddleware(ms ...middleware.Middleware) Option {
	return func(c *config) error { c.delivery = append(c.delivery, ms...); return nil }
}
func WithErrorClassifier(f ErrorClassifier) Option {
	return func(c *config) error { c.classify = f; return nil }
}
func WithForwardMetadata(keys ...string) Option {
	return func(c *config) error {
		for _, k := range keys {
			key := strings.ToLower(k)
			if err := checkKey(key); err != nil {
				return err
			}
			c.forward = append(c.forward, key)
		}
		return nil
	}
}
func WithOutbox(db transaction.Database, opts ...outbox.Option) Option {
	return func(c *config) error {
		if db == nil || c.database != nil {
			return errors.New("grpcclient: expected one outbox database")
		}
		c.database = db
		for _, opt := range opts {
			if opt == nil {
				return outbox.ErrInvalidConfig
			}
			if err := opt(&c.outbox); err != nil {
				return err
			}
		}
		return nil
	}
}

type Client struct {
	cfg             config
	conn            *grpc.ClientConn
	box             *outbox.Outbox
	mu              sync.Mutex
	started, closed bool
	calls           sync.WaitGroup
	stopOnce        sync.Once
	stopErr         error
}

var (
	_ grpc.ClientConnInterface = (*Client)(nil)
	_ transport.Server         = (*Client)(nil)
	_ Appender                 = (*Client)(nil)
)

func New(opts ...Option) (*Client, error) {
	cfg := config{timeout: 3 * time.Second, outbox: outbox.DefaultConfig()}
	for _, opt := range opts {
		if opt == nil {
			return nil, errors.New("grpcclient: nil option")
		}
		if err := opt(&cfg); err != nil {
			return nil, err
		}
	}
	if cfg.timeout <= 0 || cfg.insecure && cfg.tls != nil {
		return nil, errors.New("grpcclient: invalid timeout or conflicting TLS options")
	}
	if cfg.discovery != nil {
		if cfg.endpoint != "" {
			return nil, errors.New("grpcclient: discovery and endpoint are mutually exclusive")
		}
		if cfg.serviceName == "" {
			return nil, errors.New("grpcclient: WithDiscovery requires a service name")
		}
		cfg.endpoint = "discovery:///" + cfg.serviceName
	}
	if cfg.conn != nil && (cfg.endpoint != "" || cfg.insecure || cfg.tls != nil || len(cfg.dial) > 0) {
		return nil, errors.New("grpcclient: borrowed connection cannot be reconfigured")
	}
	if cfg.conn == nil && cfg.endpoint == "" && !cfg.outbox.WriteOnly {
		return nil, ErrNoConnection
	}
	if cfg.auth != nil {
		if cfg.credentials != nil || cfg.insecure {
			return nil, errors.New("grpcclient: WithAuth conflicts with insecure transport or explicit credentials")
		}
		if cfg.conn != nil || cfg.endpoint != "" {
			creds, err := cfg.auth.Credentials(cfg.serviceName)
			if err != nil {
				return nil, err
			}
			if creds == nil || !creds.RequireTransportSecurity() {
				return nil, errors.New("grpcclient: secure credentials required")
			}
			cfg.credentials = creds
		}
	}
	c := &Client{cfg: cfg, conn: cfg.conn}
	if cfg.database != nil {
		if cfg.policy == nil {
			return nil, errMissingPolicy
		}
		destination := cfg.destination
		if destination == "" {
			destination = cfg.serviceName
		}
		if destination == "" {
			destination = "default"
		}
		route := outbox.Route{Transport: "grpc", Destination: destination}
		box, err := outbox.New(cfg.database, route, delivery{c}, outbox.WithConfig(cfg.outbox))
		if err != nil {
			return nil, err
		}
		c.box = box
	}
	if cfg.endpoint != "" {
		conn, err := cfg.connect()
		if err != nil {
			return nil, err
		}
		c.conn = conn
	}
	return c, nil
}

func (c config) connect() (*grpc.ClientConn, error) {
	// Kratos v3.0.0 can register its selector before the global builder is initialized.
	dial := []grpc.DialOption{grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`)}
	dial = append(dial, c.dial...)
	dial = append(dial, grpc.WithDisableRetry(), grpc.WithStatsHandler(otelgrpc.NewClientHandler(otelgrpc.WithPropagators(propagation.TraceContext{}))))
	// Kratos also uses the unary timeout when starting a discovery watcher.
	// Bound that wait without shortening either caller's own deadline.
	timeout := c.timeout
	if c.database != nil && !c.outbox.WriteOnly {
		timeout = max(timeout, c.outbox.Worker.DeliveryTimeout)
	}
	opts := []kgrpc.ClientOption{kgrpc.WithEndpoint(c.endpoint), kgrpc.WithTimeout(timeout), kgrpc.WithOptions(dial...)}
	if !c.insecure {
		cfg := c.tls
		if cfg == nil {
			cfg = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		opts = append(opts, kgrpc.WithTLSConfig(cfg))
	}
	if c.discovery != nil {
		opts = append(opts, kgrpc.WithDiscovery(c.discovery))
	}
	if len(c.direct)+len(c.delivery) > 0 {
		opts = append(opts, kgrpc.WithMiddleware(func(next middleware.Handler) middleware.Handler {
			direct := middleware.Chain(c.direct...)(next)
			relay := middleware.Chain(c.delivery...)(next)
			return func(ctx context.Context, req any) (any, error) {
				if _, ok := req.([]byte); ok {
					return relay(ctx, req)
				}
				return direct(ctx, req)
			}
		}))
	}
	return kgrpc.NewClient(context.Background(), opts...)
}

func (c *Client) Start(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrClosed
	}
	if c.started {
		return fmt.Errorf("grpcclient: already started")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.conn != nil {
		c.conn.Connect()
	}
	if c.box != nil {
		if err := c.box.Start(ctx); err != nil {
			return err
		}
	}
	c.started = true
	return nil
}

func (c *Client) Stop(ctx context.Context) error {
	c.stopOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()
		ctx, cancel := context.WithTimeout(ctx, c.cfg.outbox.Worker.ShutdownTimeout)
		defer cancel()
		if c.box != nil {
			c.stopErr = c.box.Stop(ctx)
		}
		done := make(chan struct{})
		go func() { c.calls.Wait(); close(done) }()
		select {
		case <-done:
		case <-ctx.Done():
			c.stopErr = errors.Join(c.stopErr, ctx.Err())
		}
		if c.conn != nil && c.cfg.conn == nil {
			c.stopErr = errors.Join(c.stopErr, c.conn.Close())
		}
	})
	return c.stopErr
}

func (c *Client) admit() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrClosed
	}
	if c.conn == nil {
		return ErrNoConnection
	}
	c.calls.Add(1)
	return nil
}

func (c *Client) callOptions(opts []grpc.CallOption) []grpc.CallOption {
	if c.cfg.credentials == nil {
		return opts
	}
	return append(opts[:len(opts):len(opts)], grpc.PerRPCCredentials(c.cfg.credentials))
}

// Never import an untrusted actor or a user's credential from outgoing metadata.
func (c *Client) authContext(ctx context.Context) context.Context {
	if c.cfg.auth == nil {
		return ctx
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	if md == nil {
		md = metadata.MD{}
	}
	md.Delete("authorization")
	md.Delete(rpcidentity.Header)
	md.Delete("proxy-authorization")
	md.Delete("cookie")
	md.Delete(actorheader.Name)
	if actor := c.cfg.auth.ActorMetadata(ctx); actor != "" {
		md.Set(actorheader.Name, actor)
	}
	return metadata.NewOutgoingContext(ctx, md)
}

func (c *Client) Invoke(ctx context.Context, method string, req, reply any, opts ...grpc.CallOption) error {
	if err := c.admit(); err != nil {
		return err
	}
	defer c.calls.Done()
	ctx, cancel := context.WithTimeout(ctx, c.cfg.timeout)
	defer cancel()
	return c.invoke(c.authContext(ctx), method, req, reply, c.cfg.direct, opts...)
}

func (c *Client) invoke(ctx context.Context, method string, req, reply any, ms []middleware.Middleware, opts ...grpc.CallOption) error {
	call := func(ctx context.Context, request any) (any, error) {
		return reply, c.conn.Invoke(ctx, method, request, reply, c.callOptions(opts)...)
	}
	if c.cfg.conn != nil && len(ms) > 0 {
		call = middleware.Chain(ms...)(call)
	}
	_, err := call(ctx, req)
	return err
}

func (c *Client) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	if err := c.admit(); err != nil {
		return nil, err
	}
	done := sync.OnceFunc(c.calls.Done)
	opts = append(opts[:len(opts):len(opts)], grpc.OnFinish(func(error) { done() }))
	stream, err := c.conn.NewStream(c.authContext(ctx), desc, method, c.callOptions(opts)...)
	if err != nil {
		done()
	}
	return stream, err
}

func (c *Client) Requeue(ctx context.Context, id string) error {
	if c.box == nil {
		return ErrOutboxDisabled
	}
	return c.box.Requeue(ctx, id)
}

type delivery struct{ client *Client }

func (d delivery) Ready() bool {
	conn := d.client.conn
	if conn == nil {
		return false
	}
	state := conn.GetState()
	if state == connectivity.Idle {
		conn.Connect()
	}
	return state == connectivity.Ready
}
