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

	"github.com/lwbio/kit/pubsub/internal/protocol"
	amqp "github.com/rabbitmq/amqp091-go"
	"google.golang.org/protobuf/proto"
)

type Publisher struct {
	runtime *Runtime
	life    *moduleLifecycle
	cfg     publisherConfig
	mu      sync.Mutex
	events  map[string]eventBinding
	sender  *confirmedSender
	metrics *moduleMetrics
	stats   moduleStats
	logger  *slog.Logger
}
type publisherConfig struct {
	topologyConfig
	Timeout time.Duration
	Events  []PbEvent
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

// NewPublisher owns event registration, exchange setup and publishing policy.
// Configure it before its own Start. Start and Stop implement transport.Server.
func NewPublisher(r *Runtime, opts ...PublisherOption) (*Publisher, error) {
	if r == nil {
		return nil, fmt.Errorf("pubsub: runtime is required")
	}
	cfg := publisherConfig{Timeout: 10 * time.Second}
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
	if cfg.Timeout <= 0 {
		return nil, fmt.Errorf("publish timeout must be positive")
	}
	deps := r.dependencies()
	metrics, err := newModuleMetrics(deps.MeterProvider, cfg.Namespace)
	if err != nil {
		return nil, err
	}
	p := &Publisher{runtime: r, life: newModuleLifecycle(r), cfg: cfg, events: make(map[string]eventBinding), metrics: metrics, logger: deps.Logger}
	p.sender = &confirmedSender{timeout: cfg.Timeout, tracer: tracing.NewTracer(trace.SpanKindProducer, deps.Tracing...), metrics: metrics, stats: &p.stats}
	if err := p.Register(cfg.Events...); err != nil {
		return nil, err
	}
	return p, nil
}

var _ kratosTransport.Server = (*Publisher)(nil)

func (p *Publisher) Start(ctx context.Context) error { return p.life.start(ctx, p.prepare) }
func (p *Publisher) Stop(ctx context.Context) error  { return p.life.stopModule(ctx) }
func (p *Publisher) State() State                    { return p.life.State() }
func (p *Publisher) LastError() error                { return p.life.LastError() }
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
	for op := range p.events {
		if err := ctx.Err(); err != nil {
			return generationHooks{}, err
		}
		if err := ch.ExchangeDeclare(protocol.Exchange(p.cfg.Namespace, op), "topic", true, false, false, false, nil); err != nil {
			return generationHooks{}, err
		}
	}
	return generationHooks{}, nil
}

// Register declares which events this publisher owns. Call before Publisher.Start;
// exchanges are created during startup, before the first message is published.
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
	o, err := preparePublishOptions(opts)
	if err != nil {
		return o.messageID, err
	}
	binding, err := resolveEvent(event)
	if err != nil {
		return o.messageID, err
	}
	if err = binding.validateMessage(value); err != nil {
		return o.messageID, err
	}
	body, err := proto.Marshal(value)
	if err != nil {
		return o.messageID, err
	}
	return p.publishMessage(ctx, Message{ID: o.messageID, Kind: Event, Operation: binding.operation, ContentType: protobufContentType, Body: body, CorrelationID: o.correlationID, Headers: o.headers}, o)
}

type publishOptions struct {
	messageID, correlationID string
	routingKey               string
	errorOnUnroutable        bool
	headers                  amqp.Table
}

// PublishOption configures publishing. Only options returned by this package
// are supported; option state is immutable and can be reused concurrently.
type PublishOption interface{ apply(*publishOptions) error }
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

func WithCorrelationID(id string) PublishOption {
	return publishOption(func(o *publishOptions) error {
		if len(id) > 255 {
			return fmt.Errorf("pubsub: correlation ID must not exceed 255 bytes")
		}
		o.correlationID = id
		return nil
	})
}

// WithHeaders snapshots and validates metadata immediately; Publish returns any
// error. Do not mutate headers concurrently with this call. Valid repeated options
// replace headers. AMQP values support 64 nesting levels; cycles are rejected.
func WithHeaders(headers amqp.Table) PublishOption {
	snapshot, err := cloneHeaderValue(headers, 0, true)
	if err == nil {
		for key := range headers {
			name := strings.ToLower(key)
			if strings.HasPrefix(name, "pubsub-") || strings.HasPrefix(name, "x-") || name == "traceparent" || name == "tracestate" || name == "baggage" {
				err = fmt.Errorf("pubsub: reserved header %q", key)
				break
			}
		}
	}
	return publishOption(func(o *publishOptions) error {
		if err != nil {
			return err
		}
		o.headers = snapshot.(amqp.Table)
		return nil
	})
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

func (p *Publisher) publishMessage(ctx context.Context, m Message, options ...publishOptions) (id string, publishErr error) {
	var o publishOptions
	if len(options) > 0 {
		o = options[0]
	}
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
		return m.ID, err
	}
	g, lifetime, complete, err := p.life.begin()
	if err != nil {
		return m.ID, err
	}
	defer complete()
	ctx, cancel := callContext(ctx, lifetime)
	defer cancel()
	p.mu.Lock()
	_, registered := p.events[m.Operation]
	p.mu.Unlock()
	if !registered {
		return m.ID, fmt.Errorf("pubsub: event %q was not registered with publisher before Start", m.Operation)
	}
	ex, key := protocol.Exchange(p.cfg.Namespace, m.Operation), o.routingKey
	wire := m.Publishing()
	submitted = true
	err = p.sender.send(ctx, g, ex, key, true, wire)
	if errors.Is(err, ErrUnroutable) {
		p.logger.Warn("pubsub message unroutable", "event", m.Operation, "routing_key", key, "message_id", m.ID)
		if !o.errorOnUnroutable {
			err = nil
		}
	}
	return m.ID, err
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
