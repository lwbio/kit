package pubsub

import (
	"context"
	"errors"
	"fmt"
	kratosTransport "github.com/go-kratos/kratos/v3/transport"
	"github.com/lwbio/kit/pubsub/internal/protocol"
	"github.com/lwbio/kit/pubsub/internal/topology"
	"github.com/lwbio/kit/pubsub/tracing"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel/trace"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
)

// RawHandler receives the protobuf wire payload associated with its bound event.
// Return Permanent for payload decoding errors that cannot succeed on retry.
type RawHandler func(context.Context, []byte) error

// Subscriber owns subscription configuration, consumption, recovery and transfers.
// Its own Start/Stop implement Kratos transport.Server.
type Subscriber struct {
	runtime    *Runtime
	life       *moduleLifecycle
	cfg        subscriberConfig
	mu         sync.Mutex
	regs       []registration
	recovering int
	lastErr    error
	metrics    *moduleMetrics
	stats      moduleStats
	consumer   *tracing.Tracer
	sender     *confirmedSender
	logger     *slog.Logger
}
type registration struct {
	Subscription
	queue string
	slots chan struct{}
}
type subscriberConfig struct {
	topologyConfig
	ShutdownTimeout, TransferTimeout time.Duration
	Middleware                       []Middleware
}
type SubscriberOption interface{ applySubscriber(*subscriberConfig) error }
type subscriberOption func(*subscriberConfig) error

func (o subscriberOption) applySubscriber(c *subscriberConfig) error { return o(c) }
func WithTransferTimeout(timeout time.Duration) SubscriberOption {
	return subscriberOption(func(c *subscriberConfig) error { c.TransferTimeout = timeout; return nil })
}

// WithSubscriberMiddleware appends middleware around every handler on this subscriber.
func WithSubscriberMiddleware(middleware ...Middleware) SubscriberOption {
	snapshot := slices.Clone(middleware)
	return subscriberOption(func(c *subscriberConfig) error { c.Middleware = append(c.Middleware, snapshot...); return nil })
}
func NewSubscriber(r *Runtime, opts ...SubscriberOption) (*Subscriber, error) {
	if r == nil {
		return nil, fmt.Errorf("pubsub: runtime is required")
	}
	cfg := subscriberConfig{ShutdownTimeout: defaultShutdownTimeout, TransferTimeout: 10 * time.Second}
	for _, opt := range opts {
		if opt == nil {
			return nil, fmt.Errorf("nil subscriber option")
		}
		if err := opt.applySubscriber(&cfg); err != nil {
			return nil, err
		}
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.ShutdownTimeout <= 0 || cfg.TransferTimeout <= 0 {
		return nil, fmt.Errorf("subscriber timeouts must be positive")
	}
	for _, m := range cfg.Middleware {
		if m == nil {
			return nil, fmt.Errorf("nil subscriber middleware")
		}
	}
	deps := r.dependencies()
	metrics, err := newModuleMetrics(deps.MeterProvider, cfg.Namespace)
	if err != nil {
		return nil, err
	}
	s := &Subscriber{runtime: r, life: newModuleLifecycle(r), cfg: cfg, metrics: metrics, consumer: tracing.NewTracer(trace.SpanKindConsumer, deps.Tracing...), logger: deps.Logger}
	s.sender = &confirmedSender{timeout: cfg.TransferTimeout, tracer: tracing.NewTracer(trace.SpanKindProducer, deps.Tracing...), metrics: metrics, stats: &s.stats}
	return s, nil
}

var _ kratosTransport.Server = (*Subscriber)(nil)

// Start waits for bindings and consumers. Missing topology (AMQP 404) is retried
// with backoff until it exists, ctx is cancelled, or Stop is called. Declaration
// conflicts and other setup errors remain terminal.
func (s *Subscriber) Start(ctx context.Context) error {
	return s.life.start(ctx, s.prepare, nil, retryMissingTopology)
}

func retryMissingTopology(err error) bool {
	var brokerErr *amqp.Error
	return errors.As(err, &brokerErr) && brokerErr.Code == amqp.NotFound
}
func (s *Subscriber) Stop(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.ShutdownTimeout)
	defer cancel()
	return s.life.stopModule(ctx)
}
func (s *Subscriber) State() State {
	state := s.life.State()
	if state == Ready && s.health() != nil {
		return Recovering
	}
	return state
}
func (s *Subscriber) LastError() error {
	if err := s.life.LastError(); err != nil {
		return err
	}
	return s.health()
}
func (s *Subscriber) health() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.recovering > 0 {
		if s.lastErr != nil {
			return s.lastErr
		}
		return ErrUnavailable
	}
	return nil
}

// SubscribeRaw binds a raw protobuf payload handler to an enum event.
// Use Subscribe for statically checked, automatically decoded protobuf handlers.
// The queue identity combines the namespace, event and subscription identity.
func (s *Subscriber) SubscribeRaw(handler RawHandler, event PbEvent, opts ...SubscriptionOption) error {
	if handler == nil {
		return fmt.Errorf("pubsub: nil handler")
	}
	binding, err := resolveEvent(event)
	if err != nil {
		return err
	}
	return s.subscribe(handler, handler, binding, opts...)
}

// Subscribe binds a typed protobuf handler. T and P are inferred from the handler;
// P must be a pointer to T and implement proto.Message. Each delivery gets a new
// message. Decode failures are permanent; business errors keep their semantics.
func (s *Subscriber) Subscribe[T any, P interface {
	*T
	proto.Message
}](handler func(context.Context, P) error, event PbEvent, opts ...SubscriptionOption) error {
	dispatch, err := decodeHandler(handler)
	if err != nil {
		return err
	}
	binding, err := resolveEvent(event)
	if err != nil {
		return err
	}
	if err := binding.validateMessage(P(new(T))); err != nil {
		return err
	}
	// Derive identity from the business function, not the decoding closure.
	return s.subscribe(handler, dispatch, binding, opts...)
}

func (s *Subscriber) subscribe(original any, dispatch RawHandler, binding eventBinding, opts ...SubscriptionOption) error {
	if s == nil || s.runtime == nil {
		return fmt.Errorf("pubsub: subscriber requires a runtime")
	}
	sub := Subscription{}
	for _, apply := range opts {
		if apply == nil {
			return fmt.Errorf("pubsub: nil subscription option")
		}
		apply(&sub)
	}
	if !sub.explicitIdentity {
		id, err := HandlerIdentity(original)
		if err != nil {
			return err
		}
		sub.Identity = id
	}
	if sub.Identity == "" {
		return fmt.Errorf("pubsub: subscription identity must not be empty")
	}
	sub.Kind = Event
	sub.Operation = binding.operation
	sub.Handler = func(ctx context.Context, m Message) error {
		if m.ContentType != protobufContentType {
			return Permanent("INVALID_EVENT", "event payload must use protobuf encoding")
		}
		return dispatch(ctx, m.Body)
	}
	_, err := s.register(sub)
	return err
}

func decodeHandler[T any, P interface {
	*T
	proto.Message
}](handler func(context.Context, P) error) (RawHandler, error) {
	if handler == nil {
		return nil, fmt.Errorf("event handler must be a non-nil function")
	}
	return func(ctx context.Context, data []byte) error {
		payload := P(new(T))
		if err := proto.Unmarshal(data, payload); err != nil {
			return Permanent("INVALID_EVENT", "invalid protobuf event payload")
		}
		return handler(ctx, payload)
	}, nil
}

// Replay publishes a dead-letter message directly to a registered consumer group.
// It preserves the ID and starts a fresh retry budget. The caller must acknowledge
// the original dead-letter delivery only after this call succeeds. An unknown
// outcome can cause duplicates; business handlers must remain idempotent.
func (s *Subscriber) Replay(ctx context.Context, subscriptionID string, m Message) error {
	if s == nil || s.runtime == nil {
		return fmt.Errorf("pubsub: subscriber requires a runtime")
	}
	if err := m.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	var queue string
	for _, reg := range s.regs {
		if reg.Identity == subscriptionID && reg.Operation == m.Operation {
			queue = reg.queue
			break
		}
	}
	s.mu.Unlock()
	if queue == "" {
		return fmt.Errorf("pubsub: event is not registered in subscription %q", subscriptionID)
	}
	g, lifetime, complete, err := s.life.begin()
	if err != nil {
		return err
	}
	defer complete()
	ctx, cancel := callContext(ctx, lifetime)
	defer cancel()
	m.Attempt = 0
	p := m.Publishing()
	for key := range p.Headers {
		if strings.HasPrefix(key, "pubsub-dead-") || (strings.HasPrefix(key, "x-") && key != ActorHeader) {
			delete(p.Headers, key)
		}
	}
	return s.sender.send(ctx, g, "", queue, true, p)
}

func (r *Subscriber) register(s Subscription) (string, error) {
	if r.State() != Created {
		return "", fmt.Errorf("register subscriptions before Start")
	}
	if s.Handler == nil {
		return "", fmt.Errorf("nil handler")
	}
	if s.Identity == "" {
		var err error
		s.Identity, err = HandlerIdentity(s.Handler)
		if err != nil {
			return "", err
		}
	}
	if s.Kind != Event {
		return "", fmt.Errorf("invalid subscription kind")
	}
	if s.Operation == "" || len(protocol.Exchange(r.cfg.Namespace, s.Operation)) > 255 || strings.ContainsAny(s.Operation, "*#") {
		return "", fmt.Errorf("invalid event identity %q", s.Operation)
	}
	if s.BindingKeys == nil {
		s.BindingKeys = []string{"#"}
	}
	if len(s.BindingKeys) == 0 {
		return "", fmt.Errorf("binding keys must not be empty")
	}
	for _, key := range s.BindingKeys {
		if len(key) > 255 {
			return "", fmt.Errorf("binding key exceeds 255 bytes")
		}
	}
	s.BindingKeys = slices.Clone(s.BindingKeys)
	if s.Concurrency == 0 {
		s.Concurrency = 1
	}
	if s.Prefetch == 0 {
		s.Prefetch = 4
	}
	if s.Concurrency < 1 || s.Prefetch < s.Concurrency {
		return "", fmt.Errorf("prefetch must be >= concurrency > 0")
	}
	if s.Retries == nil {
		s.Retries = []time.Duration{time.Second, 10 * time.Second, 60 * time.Second}
	}
	for _, d := range s.Retries {
		if d < time.Millisecond {
			return "", fmt.Errorf("retry delays must be >= 1ms")
		}
	}
	s.Retries = append([]time.Duration{}, s.Retries...)
	id := s.Identity
	queue := protocol.Queue(r.cfg.Namespace, s.Operation, id)
	chain := append(append([]Middleware(nil), r.cfg.Middleware...), s.Middleware...)
	handler, err := wrapHandler(s.Handler, chain)
	if err != nil {
		return "", err
	}
	s.Handler = handler
	s.Middleware = append([]Middleware(nil), s.Middleware...)
	// Middleware factories are application code: never call them under r.mu.
	err = r.life.configure(func() error {
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, existing := range r.regs {
			if existing.queue == queue {
				return fmt.Errorf("duplicate subscription %q for event %q", id, s.Operation)
			}
		}
		r.regs = append(r.regs, registration{Subscription: s, queue: queue, slots: make(chan struct{}, s.Concurrency)})
		return nil
	})
	return queue, err
}

func (r *Subscriber) declareSubscription(ch *amqp.Channel, reg registration) error {
	if err := topology.Declare(ch, topology.Subscription{Queue: reg.queue, Retries: reg.Retries}); err != nil {
		return err
	}
	for _, key := range reg.BindingKeys {
		if err := ch.QueueBind(reg.queue, key, protocol.Exchange(r.cfg.Namespace, reg.Operation), false, nil); err != nil {
			return err
		}
	}
	return nil
}

type subscriberGeneration struct {
	cancel    context.CancelFunc
	consumers []*subscriptionConsumer
	workers   sync.WaitGroup
	timeout   time.Duration
}

func (s *Subscriber) prepare(ctx context.Context, g *generation) (generationHooks, error) {
	ctx, cancel := context.WithCancel(ctx)
	group := &subscriberGeneration{cancel: cancel, timeout: s.cfg.ShutdownTimeout}
	ok := false
	defer func() {
		if !ok {
			group.close()
		}
	}()
	ch, err := g.channel()
	if err != nil {
		return generationHooks{}, err
	}
	defer ch.Close()
	stop := context.AfterFunc(ctx, func() { _ = ch.Close() })
	defer stop()
	// This subscriber freezes its registrations before its own Start.
	for _, reg := range s.regs {
		if err := ctx.Err(); err != nil {
			return generationHooks{}, err
		}
		if err := s.declareSubscription(ch, reg); err != nil {
			return generationHooks{}, err
		}
	}
	for _, reg := range s.regs {
		epoch, err := s.openConsumer(ctx, g, reg, false)
		if err != nil {
			return generationHooks{}, err
		}
		group.consumers = append(group.consumers, &subscriptionConsumer{r: s, owner: group, g: g, reg: reg, ctx: ctx, first: epoch, drain: make(chan struct{})})
	}
	ok = true
	return generationHooks{start: group.start, drain: group.drain, close: group.close}, nil
}
func (s *subscriberGeneration) start() {
	for _, c := range s.consumers {
		s.workers.Add(1)
		go c.run()
	}
}
func (s *subscriberGeneration) close() {
	s.cancel()
	for _, c := range s.consumers {
		c.first.cancel()
		go c.first.close()
	}
}
func (s *subscriberGeneration) drain(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	for _, c := range s.consumers {
		c.stopAccepting()
	}
	done := make(chan struct{})
	go func() { s.workers.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.close()
		return ctx.Err()
	}
}
