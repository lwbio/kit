// Package pubsub provides protobuf event publishing and durable RabbitMQ subscriptions.
package pubsub

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lwbio/kit/pubsub/internal/transport"
	"github.com/lwbio/kit/pubsub/tracing"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel/metric"
)

type State string

const (
	Created    State = "created"
	Starting   State = "starting"
	Ready      State = "ready"
	Recovering State = "recovering"
	Draining   State = "draining"
	Closed     State = "closed"
)

type observability struct {
	Logger        *slog.Logger
	MeterProvider metric.MeterProvider
	Tracing       []tracing.Option
}
type config struct {
	URL                string
	PublishConcurrency int
	observability
}

type generation struct {
	session *transport.Session
	ctx     context.Context
	cancel  context.CancelFunc
}

func (g *generation) close()                          { g.cancel(); g.session.Close() }
func (g *generation) channel() (*amqp.Channel, error) { return g.session.Conn.Channel() }

// Runtime owns only shared connections. Upper-level objects acquire a lease on
// Start and release it on Stop; an idle Runtime can be reused by new objects.
type Runtime struct {
	cfg        config
	mu         sync.Mutex
	run        *connectionRun
	users      int
	reconnects atomic.Int64
	metrics    *connectionMetrics
}
type connectionRun struct {
	ctx     context.Context
	cancel  context.CancelFunc
	done    chan struct{}
	mu      sync.Mutex
	changed chan struct{}
	gen     *generation
	err     error
}
type connectionLease struct {
	runtime *Runtime
	run     *connectionRun
	once    sync.Once
}

// Option configures connection resources and shared observability dependencies.
type Option func(*config)

func WithPublishConcurrency(concurrency int) Option {
	return func(c *config) { c.PublishConcurrency = concurrency }
}
func WithLogger(logger *slog.Logger) Option { return func(c *config) { c.Logger = logger } }
func WithMeterProvider(provider metric.MeterProvider) Option {
	return func(c *config) { c.MeterProvider = provider }
}
func WithTracing(options ...tracing.Option) Option {
	snapshot := slices.Clone(options)
	return func(c *config) { c.Tracing = append(c.Tracing, snapshot...) }
}

// New creates a reusable connection manager. Register Publisher and Subscriber
// with Kratos; Runtime deliberately does not expose Start or Stop.
func New(url string, opts ...Option) (*Runtime, error) {
	cfg := config{URL: url, PublishConcurrency: 2, observability: observability{Logger: slog.Default()}}
	for _, opt := range opts {
		if opt == nil {
			return nil, fmt.Errorf("pubsub: nil runtime option")
		}
		opt(&cfg)
	}
	if cfg.URL == "" {
		return nil, fmt.Errorf("RabbitMQ URL is required")
	}
	if cfg.PublishConcurrency < 1 || cfg.PublishConcurrency > 32 {
		return nil, fmt.Errorf("publish concurrency must be between 1 and 32")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	for _, opt := range cfg.Tracing {
		if opt == nil {
			return nil, fmt.Errorf("nil tracing option")
		}
	}
	metrics, err := newConnectionMetrics(cfg.MeterProvider)
	if err != nil {
		return nil, err
	}
	return &Runtime{cfg: cfg, metrics: metrics}, nil
}
func (r *Runtime) dependencies() observability { return r.cfg.observability }

// start and stop manage connection usage, not upper-level setup or shutdown.
func (r *Runtime) start() *connectionLease {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.run == nil {
		ctx, cancel := context.WithCancel(context.Background())
		r.run = &connectionRun{ctx: ctx, cancel: cancel, done: make(chan struct{}), changed: make(chan struct{})}
		go r.supervise(r.run)
	}
	r.users++
	return &connectionLease{runtime: r, run: r.run}
}
func (l *connectionLease) release() { l.once.Do(func() { l.runtime.stop(l.run) }) }
func (r *Runtime) stop(run *connectionRun) {
	r.mu.Lock()
	r.users--
	last := r.users == 0
	if last {
		r.run = nil
		run.cancel()
	}
	r.mu.Unlock()
	if last {
		<-run.done
	}
}
func (run *connectionRun) set(g *generation, err error) {
	run.mu.Lock()
	defer run.mu.Unlock()
	run.gen, run.err = g, err
	close(run.changed)
	run.changed = make(chan struct{})
}
func (l *connectionLease) wait(ctx context.Context) (*generation, error) {
	for {
		l.run.mu.Lock()
		g, err, changed := l.run.gen, l.run.err, l.run.changed
		l.run.mu.Unlock()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if g != nil && g.ctx.Err() == nil {
			return g, nil
		}
		if err != nil {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-l.run.ctx.Done():
			return nil, ErrClosed
		case <-changed:
		}
	}
}
func (r *Runtime) dial(ctx context.Context) (*generation, error) {
	session, err := transport.DialWithPublishers(ctx, r.cfg.URL, r.cfg.PublishConcurrency)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, session.Close)
	defer stop()
	version, _ := session.Conn.Properties["version"].(string)
	var major, minor int
	if _, err := fmt.Sscanf(version, "%d.%d", &major, &minor); err != nil || major < 4 || major == 4 && minor < 2 {
		session.Close()
		return nil, fmt.Errorf("RabbitMQ 4.2 or newer is required (server %q)", version)
	}
	genCtx, cancel := context.WithCancel(ctx)
	return &generation{session: session, ctx: genCtx, cancel: cancel}, nil
}
func (r *Runtime) supervise(run *connectionRun) {
	defer close(run.done)
	backoff := time.Second
	connected := false
	for run.ctx.Err() == nil {
		start := time.Now()
		g, err := r.dial(run.ctx)
		if err != nil {
			run.set(nil, err)
			r.metrics.attempt(run.ctx, err)
			if !waitBackoff(run.ctx, nil, backoff) {
				return
			}
			backoff = min(2*backoff, 30*time.Second)
			continue
		}
		if connected {
			r.reconnects.Add(1)
			r.metrics.recovered(run.ctx, time.Since(start))
		}
		connected, backoff = true, time.Second
		run.set(g, nil)
		select {
		case <-run.ctx.Done():
			g.close()
			return
		case <-g.session.Done():
		}
		g.close()
		run.set(nil, ErrUnavailable)
		if !waitBackoff(run.ctx, nil, backoff) {
			return
		}
	}
}
func waitBackoff(ctx context.Context, stop <-chan struct{}, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-stop:
		return false
	case <-timer.C:
		return true
	}
}
