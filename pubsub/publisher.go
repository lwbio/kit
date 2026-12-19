package pubsub

import (
	"context"
	"errors"
	"fmt"
	kratosTransport "github.com/go-kratos/kratos/v3/transport"
	"github.com/google/uuid"
	"github.com/lwbio/kit/pubsub/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/lwbio/kit/internal/actorheader"
	"github.com/lwbio/kit/outbox"
	"github.com/lwbio/kit/pubsub/internal/protocol"
	amqp "github.com/rabbitmq/amqp091-go"
	"google.golang.org/protobuf/proto"
)

// PublisherMiddleware wraps Publish and Append, outermost first. Call next
// synchronously once to send or persist the event, or return an error to abort.
// Only Headers may be changed. Relay deliveries and retries bypass this chain.
type PublisherMiddleware func(PublishHandler) PublishHandler
type PublishHandler func(context.Context, Publication) error

// Publication exposes the encoded event metadata and per-call writable headers.
// The message payload and delivery mode remain under publisher control.
type Publication struct {
	Headers    amqp.Table
	message    Message
	generation *generation
	options    publishOptions
}

func (p Publication) ID() string          { return p.message.ID }
func (p Publication) Operation() string   { return p.message.Operation }
func (p Publication) Transactional() bool { return p.generation == nil }

type Publisher struct {
	publish  PublishHandler
	box      *outbox.Outbox
	runtime  *Runtime
	life     *moduleLifecycle
	cfg      publisherConfig
	mu       sync.Mutex
	events   map[string]eventBinding
	declared map[string]*generation
	sender   *confirmedSender
	metrics  *moduleMetrics
	stats    moduleStats
	logger   *slog.Logger
}
type publisherConfig struct {
	topologyConfig
	transactional            *transactionConfig
	destination              string
	Timeout, ShutdownTimeout time.Duration
	Events                   []PbEvent
	middleware               []PublisherMiddleware
}
type PublisherOption interface{ applyPublisher(*publisherConfig) error }
type publisherOption func(*publisherConfig) error

func (o publisherOption) applyPublisher(c *publisherConfig) error { return o(c) }
func WithPublishTimeout(timeout time.Duration) PublisherOption {
	return publisherOption(func(c *publisherConfig) error { c.Timeout = timeout; return nil })
}
func WithEvents(events ...PbEvent) PublisherOption {
	snapshot := append([]PbEvent(nil), events...)
	return publisherOption(func(c *publisherConfig) error { c.Events = append(c.Events, snapshot...); return nil })
}

func WithPublisherMiddleware(ms ...PublisherMiddleware) PublisherOption {
	snapshot := append([]PublisherMiddleware(nil), ms...)
	return publisherOption(func(c *publisherConfig) error {
		c.middleware = append(c.middleware, snapshot...)
		return nil
	})
}

// NewPublisher owns event registration, exchange setup and publishing policy.
// Configure it before its own Start. Start and Stop implement transport.Server.
func NewPublisher(r *Runtime, opts ...PublisherOption) (*Publisher, error) {
	if r == nil {
		return nil, fmt.Errorf("pubsub: runtime is required")
	}
	cfg := publisherConfig{destination: "default", ShutdownTimeout: defaultShutdownTimeout, Timeout: 10 * time.Second}
	for _, opt := range opts {
		if opt == nil {
			return nil, fmt.Errorf("nil publisher option")
		}
		if err := opt.applyPublisher(&cfg); err != nil {
			return nil, err
		}
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.Timeout <= 0 || cfg.ShutdownTimeout <= 0 {
		return nil, fmt.Errorf("publisher timeouts must be positive")
	}
	deps := r.dependencies()
	metrics, err := newModuleMetrics(deps.MeterProvider, cfg.Namespace)
	if err != nil {
		return nil, err
	}
	p := &Publisher{
		runtime: r, life: newModuleLifecycle(r), cfg: cfg,
		events: make(map[string]eventBinding), declared: make(map[string]*generation),
		metrics: metrics, logger: deps.Logger,
	}
	p.publish = p.submit
	for i := len(cfg.middleware) - 1; i >= 0; i-- {
		if cfg.middleware[i] == nil {
			return nil, fmt.Errorf("pubsub: nil publisher middleware")
		}
		p.publish = cfg.middleware[i](p.publish)
		if p.publish == nil {
			return nil, fmt.Errorf("pubsub: publisher middleware returned nil handler")
		}
	}
	p.sender = &confirmedSender{timeout: cfg.Timeout, tracer: tracing.NewTracer(trace.SpanKindProducer, deps.Tracing...), metrics: metrics, stats: &p.stats}
	if err := p.Register(cfg.Events...); err != nil {
		return nil, err
	}
	if cfg.transactional != nil {
		route := outbox.Route{Transport: "amqp", Destination: cfg.destination}
		p.box, err = outbox.New(cfg.transactional.manager, route, amqpDelivery{p}, cfg.transactional.options...)
		if err != nil {
			return nil, err
		}
	}
	return p, nil
}

var _ kratosTransport.Server = (*Publisher)(nil)

func (p *Publisher) Start(ctx context.Context) error {
	if p.box != nil {
		return p.life.start(ctx, p.prepare, p.box, nil)
	}
	return p.life.start(ctx, p.prepare, nil, nil)
}
func (p *Publisher) Stop(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, p.cfg.ShutdownTimeout)
	defer cancel()
	return p.life.stopModule(ctx)
}
func (p *Publisher) State() State     { return p.life.State() }
func (p *Publisher) LastError() error { return p.life.LastError() }
func (p *Publisher) prepare(ctx context.Context, g *generation) (generationHooks, error) {
	ch, err := g.channel()
	if err != nil {
		return generationHooks{}, err
	}
	defer ch.Close()
	stop := context.AfterFunc(ctx, func() { _ = ch.Close() })
	defer stop()
	p.mu.Lock()
	defer p.mu.Unlock()
	clear(p.declared)
	for op := range p.events {
		if err := ctx.Err(); err != nil {
			return generationHooks{}, err
		}
		if err := ch.ExchangeDeclare(protocol.Exchange(p.cfg.Namespace, op), "topic", true, false, false, false, nil); err != nil {
			return generationHooks{}, err
		}
		p.declared[op] = g
	}
	return generationHooks{}, nil
}

// ensureExchange serializes first use and remembers declarations per connection.
func (p *Publisher) ensureExchange(ctx context.Context, g *generation, op string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.declared[op] == g {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ch, err := g.channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	stop := context.AfterFunc(ctx, func() { _ = ch.Close() })
	defer stop()
	if err := ch.ExchangeDeclare(protocol.Exchange(p.cfg.Namespace, op), "topic", true, false, false, false, nil); err != nil {
		return err
	}
	p.declared[op] = g
	return nil
}

// Register selects exchanges to declare at startup. Other events are declared on demand.
func (p *Publisher) Register(events ...PbEvent) error {
	bindings := make([]eventBinding, 0, len(events))
	for _, event := range events {
		binding, err := resolveEvent(event)
		if err != nil {
			return err
		}
		if len(protocol.Exchange(p.cfg.Namespace, binding.operation)) > 255 {
			return fmt.Errorf("pubsub: exchange name exceeds 255 bytes")
		}
		bindings = append(bindings, binding)
	}
	return p.life.configure(func() error {
		p.mu.Lock()
		defer p.mu.Unlock()
		seen := make(map[string]eventBinding)
		for _, binding := range bindings {
			for _, previous := range []eventBinding{p.events[binding.operation], seen[binding.operation]} {
				if previous.operation != "" && previous.messageName != binding.messageName {
					return fmt.Errorf("conflicting event identity %q", binding.operation)
				}
			}
			seen[binding.operation] = binding
		}
		for op, binding := range seen {
			p.events[op] = binding
		}
		return nil
	})
}

// Publish returns the message ID and waits for the broker's confirmation.
// The ID is also returned on an unknown outcome; reuse it with WithMessageID
// if the caller decides to retry.
func (p *Publisher) Publish(ctx context.Context, event PbEvent, value proto.Message, opts ...PublishOption) (string, error) {
	if p == nil || p.runtime == nil {
		return "", fmt.Errorf("pubsub: publisher requires a runtime")
	}
	g, lifetime, complete, err := p.life.begin()
	if err != nil {
		// Preserve a caller-supplied ID even when admission fails.
		o, _ := preparePublishOptions(opts)
		return o.messageID, err
	}
	defer complete()
	ctx, cancel := callContext(ctx, lifetime)
	defer cancel()
	return p.dispatch(ctx, event, value, opts, g)
}

func (p *Publisher) dispatch(ctx context.Context, event PbEvent, value proto.Message, opts []PublishOption, g *generation) (string, error) {
	m, o, err := encodeEvent(event, value, opts)
	if err != nil {
		return o.messageID, err
	}
	if len(p.cfg.middleware) > 0 && m.Headers == nil {
		m.Headers = make(amqp.Table)
	}
	return m.ID, p.publish(ctx, Publication{Headers: m.Headers, message: m, generation: g, options: o})
}

func (p *Publisher) submit(ctx context.Context, req Publication) error {
	if len(p.cfg.middleware) > 0 {
		if err := validateHeaderNames(req.Headers, true); err != nil {
			return err
		}
		snapshot, err := cloneHeaderValue(req.Headers, 0, true)
		if err != nil {
			return err
		}
		req.message.Headers = snapshot.(amqp.Table)
	}
	if req.Transactional() {
		return p.appendMessage(ctx, req.message, req.options)
	}
	return p.publishMessage(ctx, req.generation, req.message, req.options)
}

func encodeEvent(event PbEvent, value proto.Message, opts []PublishOption) (Message, publishOptions, error) {
	o, err := preparePublishOptions(opts)
	if err != nil {
		return Message{}, o, err
	}
	binding, err := resolveEvent(event)
	if err != nil {
		return Message{}, o, err
	}
	if err = binding.validateMessage(value); err != nil {
		return Message{}, o, err
	}
	body, err := proto.Marshal(value)
	if err != nil {
		return Message{}, o, err
	}
	if o.messageID == "" {
		o.messageID = uuid.NewString()
	}
	return Message{ID: o.messageID, Kind: Event, Operation: binding.operation, ContentType: protobufContentType, Body: body, Headers: o.headers}, o, nil
}

type publishOptions struct {
	messageID         string
	routingKey        string
	errorOnUnroutable bool
	headers           amqp.Table
}

// PublishOption configures publishing. Only options returned by this package
// are supported; option state is immutable and can be reused concurrently.
type PublishOption interface {
	apply(*publishOptions) error
}

type publishOption func(*publishOptions) error

func (f publishOption) apply(o *publishOptions) error { return f(o) }

// WithRoutingKey selects topic routing independently of the event identity.
func WithRoutingKey(key string) PublishOption {
	return publishOption(func(o *publishOptions) error {
		if len(key) > 255 {
			return fmt.Errorf("pubsub: routing key exceeds 255 bytes")
		}
		o.routingKey = key
		return nil
	})
}

// WithErrorOnUnroutable makes an unmatched publish return ErrUnroutable.
// By default unmatched messages are logged and Publish returns nil after confirmation.
func WithErrorOnUnroutable() PublishOption {
	return publishOption(func(o *publishOptions) error { o.errorOnUnroutable = true; return nil })
}

func WithMessageID(id string) PublishOption {
	return publishOption(func(o *publishOptions) error {
		if len(id) > 255 {
			return fmt.Errorf("pubsub: message ID must not exceed 255 bytes")
		}
		o.messageID = id
		return nil
	})
}

// WithHeaders snapshots and validates metadata immediately; Publish returns any
// error. Do not mutate headers concurrently with this call. Valid repeated options
// replace headers. AMQP values support 64 nesting levels; cycles are rejected.
func WithHeaders(headers amqp.Table) PublishOption {
	snapshot, err := cloneHeaderValue(headers, 0, true)
	if err == nil {
		err = validateHeaderNames(headers, false)
	}
	return publishOption(func(o *publishOptions) error {
		if err != nil {
			return err
		}
		o.headers = snapshot.(amqp.Table)
		return nil
	})
}

// ActorHeader is reserved for publisher middleware and survives dead-letter replay.
const ActorHeader = actorheader.Name

func validateHeaderNames(headers amqp.Table, middleware bool) error {
	for key := range headers {
		if middleware && key == ActorHeader {
			continue
		}
		name := strings.ToLower(key)
		if name == "authorization" || name == "proxy-authorization" || name == "cookie" || strings.HasPrefix(name, "pubsub-") || strings.HasPrefix(name, "x-") || name == "traceparent" || name == "tracestate" || name == "baggage" {
			return fmt.Errorf("pubsub: reserved header %q", key)
		}
	}
	return nil
}

func preparePublishOptions(opts []PublishOption) (publishOptions, error) {
	var o publishOptions
	var firstErr error
	for _, option := range opts {
		var err error
		if option == nil {
			err = fmt.Errorf("pubsub: nil publish option")
		} else {
			err = option.apply(&o)
		}
		if firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		return o, firstErr
	}
	// Only the final selected snapshot is copied, once per publish.
	copied, err := cloneHeaderValue(o.headers, 0, false)
	o.headers = copied.(amqp.Table)
	return o, err
}

func cloneHeaderValue(value any, depth int, validate bool) (any, error) {
	if validate && depth > 64 {
		return nil, fmt.Errorf("pubsub: headers exceed 64 nesting levels or contain a cycle")
	}
	switch v := value.(type) {
	case amqp.Table:
		if v == nil {
			return amqp.Table(nil), nil
		}
		result := make(amqp.Table, len(v))
		for k, item := range v {
			if validate && len(k) > 255 {
				return nil, fmt.Errorf("pubsub: header keys must not exceed 255 bytes")
			}
			copied, err := cloneHeaderValue(item, depth+1, validate)
			if err != nil {
				return nil, err
			}
			result[k] = copied
		}
		return result, nil
	case []any:
		if v == nil {
			return []any(nil), nil
		}
		result := make([]any, len(v))
		for i, item := range v {
			copied, err := cloneHeaderValue(item, depth+1, validate)
			if err != nil {
				return nil, err
			}
			result[i] = copied
		}
		return result, nil
	case []byte:
		return append([]byte(nil), v...), nil
	default:
		// Validate scalars without recursively visiting caller-owned containers.
		if validate {
			if err := (amqp.Table{"value": value}).Validate(); err != nil {
				return nil, fmt.Errorf("pubsub: invalid header value: %w", err)
			}
		}
		return value, nil
	}
}

func (p *Publisher) publishMessage(ctx context.Context, g *generation, m Message, o publishOptions) (publishErr error) {
	start := time.Now()
	submitted := false
	defer func() {
		if !submitted {
			p.metrics.recordPublish(ctx, string(m.Kind), start, publishErr)
		}
	}()
	if m.ID == "" {
		m.ID = uuid.NewString()
	}
	if err := m.Validate(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if g.ctx.Err() != nil {
		return ErrUnavailable
	}
	if len(protocol.Exchange(p.cfg.Namespace, m.Operation)) > 255 {
		return fmt.Errorf("pubsub: exchange name exceeds 255 bytes")
	}
	if err := p.ensureExchange(ctx, g, m.Operation); err != nil {
		return err
	}
	ex, key := protocol.Exchange(p.cfg.Namespace, m.Operation), o.routingKey
	wire := m.Publishing()
	submitted = true
	err := p.sender.send(ctx, g, ex, key, true, wire)
	if errors.Is(err, ErrUnroutable) {
		p.logger.Warn("pubsub message unroutable", "event", m.Operation, "routing_key", key, "message_id", m.ID)
		if !o.errorOnUnroutable {
			err = nil
		}
	}
	return err
}

// confirmedSender is the internal encoded-message seam used by both event
// publishing and subscription transfers. It has no event registry or routing policy.
type confirmedSender struct {
	timeout time.Duration
	tracer  *tracing.Tracer
	metrics *moduleMetrics
	stats   *moduleStats
}

func (s *confirmedSender) send(ctx context.Context, g *generation, ex, key string, mandatory bool, p amqp.Publishing) error {
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	ctx, span := s.tracer.Start(ctx, "pubsub.publish", tracing.NewPublishingCarrier(&p))
	defer span.End()
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		p.CorrelationId = sc.TraceID().String()
	}
	err := g.session.PublishObserved(ctx, ex, key, mandatory, p, func(wait time.Duration) {
		s.metrics.publishWait.Record(ctx, wait.Seconds(), metric.WithAttributes(s.metrics.attrs(p.Type, "")...))
	})
	s.metrics.recordPublish(ctx, p.Type, start, err)
	span.SetAttributes(attribute.String("messaging.message.id", p.MessageId), attribute.String("messaging.destination.name", key))
	if err == nil {
		s.stats.published.Add(1)
	}
	if errors.Is(err, ErrUnroutable) {
		s.stats.unroutable.Add(1)
	}
	if errors.Is(err, ErrUnknown) {
		s.stats.unknown.Add(1)
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "publish failed")
	}
	return err
}
