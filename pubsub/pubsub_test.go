package pubsub

import (
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kratosTransport "github.com/go-kratos/kratos/v3/transport"
	"github.com/google/uuid"
	"github.com/lwbio/kit/idem"
	v1 "github.com/lwbio/kit/internal/testpb"
	"github.com/lwbio/kit/outbox"
	"github.com/lwbio/kit/pubsub/internal/protocol"
	"github.com/lwbio/kit/pubsub/internal/topology"
	"github.com/lwbio/kit/transaction"
	"github.com/lwbio/kit/transaction/gorm"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func TestEventContractAndMetadata(t *testing.T) {
	r, err := New("amqp://localhost")
	if err != nil {
		t.Fatal(err)
	}
	publisher, _ := NewPublisher(r, WithEvents(v1.Event_EVENT_ITEM_CREATED, v1.Event_EVENT_ITEM_DELETED))
	subscriber, _ := NewSubscriber(r)
	if err := subscriber.Subscribe(func(context.Context, *v1.ItemDeletedEvent) error { return nil }, v1.Event_EVENT_ITEM_CREATED); err == nil {
		t.Fatal("mismatched handler payload accepted")
	}
	if _, err := publisher.Publish(context.Background(), v1.Event_EVENT_ITEM_CREATED, &v1.ItemDeletedEvent{}); err == nil {
		t.Fatal("mismatched publish payload accepted")
	}
	if _, err := publisher.Publish(context.Background(), v1.Event_EVENT_ITEM_CREATED, (*v1.ItemCreatedEvent)(nil)); err == nil {
		t.Fatal("nil publish payload accepted")
	}
	for _, key := range []string{"pubsub-version", "PUBSUB-attempt", "traceparent", "x-death"} {
		if _, err := publisher.Publish(context.Background(), v1.Event_EVENT_ITEM_CREATED, &v1.ItemCreatedEvent{}, WithHeaders(amqp.Table{key: "spoof"})); err == nil {
			t.Fatalf("reserved header accepted: %s", key)
		}
	}
	original := []byte("original")
	option := WithHeaders(amqp.Table{"nested": amqp.Table{"bytes": original}})
	original[0] = 'X'
	first, err := preparePublishOptions([]PublishOption{option})
	if err != nil {
		t.Fatal(err)
	}
	first.headers["nested"].(amqp.Table)["bytes"].([]byte)[0] = 'Y'
	second, err := preparePublishOptions([]PublishOption{option})
	if err != nil || string(second.headers["nested"].(amqp.Table)["bytes"].([]byte)) != "original" {
		t.Fatalf("header snapshots shared: %v", err)
	}
	id, err := publisher.Publish(context.Background(), v1.Event_EVENT_ITEM_CREATED, &v1.ItemCreatedEvent{}, WithMessageID("stable-id"))
	if id != "stable-id" || !errors.Is(err, ErrUnavailable) {
		t.Fatalf("unstarted publish: %s %v", id, err)
	}
	decoder, err := decodeHandler(func(context.Context, *v1.ItemCreatedEvent) error {
		t.Fatal("invalid payload invoked handler")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var failure *Failure
	if !errors.As(decoder(context.Background(), []byte{0xff}), &failure) {
		t.Fatal("decode failure is not permanent")
	}

	message := Message{ID: "id", Kind: Event, Operation: "kit.testing.v1.Event.CREATED", ContentType: protobufContentType, Attempt: 2}
	wire := message.Publishing()
	if wire.Headers["pubsub-version"] != int32(1) {
		t.Fatal("missing new protocol version")
	}
	decoded, err := protocol.Decode(amqp.Delivery{Headers: wire.Headers, Type: wire.Type, MessageId: wire.MessageId, ContentType: wire.ContentType})
	if err != nil || decoded.Attempt != 2 || decoded.Operation != message.Operation {
		t.Fatalf("wire round trip: %v %v", decoded, err)
	}
	wire.Headers["pubsub-kind"] = "request"
	if _, err := protocol.Decode(amqp.Delivery{Headers: wire.Headers, Type: "request", MessageId: wire.MessageId, ContentType: wire.ContentType}); err == nil {
		t.Fatal("request protocol accepted")
	}
	if err := subscriber.Subscribe(func(context.Context, *v1.ItemCreatedEvent) error { return nil }, v1.Event_EVENT_ITEM_CREATED, WithSubscription("stable")); err != nil {
		t.Fatal(err)
	}
	if err := subscriber.Subscribe(func(context.Context, *v1.ItemCreatedEvent) error { return nil }, v1.Event_EVENT_ITEM_CREATED, WithSubscription("stable")); err == nil {
		t.Fatal("duplicate registration accepted")
	}
}

func TestBrokerDeliveryRecoveryAndDrain(t *testing.T) {
	url := os.Getenv("PUBSUB_TEST_AMQP_URL")
	if url == "" {
		t.Skip("set PUBSUB_TEST_AMQP_URL to a disposable RabbitMQ 4.2+ broker")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	namespace := "pubsub_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	r, err := New(url)
	if err != nil {
		t.Fatal(err)
	}
	subscriber, _ := NewSubscriber(r, WithNamespace(namespace))
	publisher, _ := NewPublisher(r, WithEvents(v1.Event_EVENT_ITEM_CREATED, v1.Event_EVENT_ITEM_DELETED), WithNamespace(namespace))
	var mu sync.Mutex
	attempts := map[string]int{}
	delivered := make(chan Message, 16)
	started, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	handler := func(ctx context.Context, event *v1.ItemCreatedEvent) error {
		m, ok := MessageFromContext(ctx)
		if !ok {
			return Permanent("NO_METADATA", "missing context")
		}
		mu.Lock()
		attempts[event.Id]++
		count := attempts[event.Id]
		mu.Unlock()
		switch event.Id {
		case "retry":
			if count == 1 {
				return Retryable(errors.New("transient failure"))
			}
		case "permanent":
			return Permanent("INVALID", "invalid event")
		case "plain":
			return errors.New("private business error")
		case "panic":
			panic("private panic")
		case "exhaust":
			return Retryable(errors.New("always failing"))
		case "drain":
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if event.Id == "trace" && !trace.SpanContextFromContext(ctx).IsValid() {
			return Permanent("TRACE", "trace lost")
		}
		delivered <- m
		return nil
	}
	if err := subscriber.Subscribe(handler, v1.Event_EVENT_ITEM_CREATED, WithSubscription("consumer"), WithConcurrency(1, 4), WithRetries(20*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
		stopCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_ = subscriber.Stop(stopCtx)
		_ = publisher.Stop(stopCtx)
	})
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	queue := protocol.Queue(namespace, "kit.testing.v1.ItemCreatedEvent", "consumer")
	exchange := protocol.Exchange(namespace, "kit.testing.v1.ItemCreatedEvent")
	defer func() {
		// Run before closing the administrative connection.
		releaseOnce.Do(func() { close(release) })
		stopCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_ = subscriber.Stop(stopCtx)
		_ = publisher.Stop(stopCtx)
		for _, q := range []string{queue, topology.RetryQueue(queue, 1), topology.DeadQueue(queue)} {
			_, _ = ch.QueueDelete(q, false, false, false)
		}
		_ = ch.ExchangeDelete(exchange, false, false)
		_ = ch.ExchangeDelete(protocol.Exchange(namespace, "kit.testing.v1.ItemDeletedEvent"), false, false)
	}()
	if err := publisher.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := subscriber.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if subscriber.State() != Ready {
		t.Fatal("not ready after start")
	}
	publish := func(eventID string, extra ...PublishOption) {
		t.Helper()
		opts := append([]PublishOption{WithMessageID(eventID), WithHeaders(amqp.Table{"tenant": "example"})}, extra...)
		if id, err := publisher.Publish(ctx, v1.Event_EVENT_ITEM_CREATED, &v1.ItemCreatedEvent{Id: eventID}, opts...); err != nil || id != eventID {
			t.Fatalf("publish %s: %s %v", eventID, id, err)
		}
	}
	receive := func(id string) Message {
		t.Helper()
		select {
		case m := <-delivered:
			if m.ID != id {
				t.Fatalf("received %q, want %q", m.ID, id)
			}
			return m
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return Message{}
		}
	}
	publish("retry")
	m := receive("retry")
	if m.Attempt != 1 || m.Headers["tenant"] != "example" {
		t.Fatalf("retry metadata lost: %+v", m)
	}
	for id, want := range map[string]struct{ reason, code string }{
		"permanent": {"permanent_error", "INVALID"},
		"exhaust":   {"retries_exhausted", "RETRIES_EXHAUSTED"},
		"plain":     {"handler_error", "HANDLER_ERROR"},
		"panic":     {"handler_panic", "HANDLER_PANIC"},
	} {
		publish(id)
		var dead amqp.Delivery
		eventually(t, ctx, func() bool {
			d, ok, err := ch.Get(topology.DeadQueue(queue), true)
			if err != nil {
				t.Fatal(err)
			}
			if ok {
				dead = d
			}
			return ok
		})
		if dead.MessageId != id || dead.Headers[protocol.DeadReasonHeader] != want.reason || dead.Headers[protocol.DeadCodeHeader] != want.code {
			t.Fatalf("wrong dead letter: %+v", dead)
		}
	}
	// Decode failures bypass the business handler and go straight to dead letters.
	binding, _ := resolveEvent(v1.Event_EVENT_ITEM_CREATED)
	if err := ch.PublishWithContext(ctx, exchange, "", true, false, (Message{ID: "malformed", Kind: Event, Operation: binding.operation, ContentType: protobufContentType, Body: []byte{0xff}}).Publishing()); err != nil {
		t.Fatal(err)
	}
	eventually(t, ctx, func() bool {
		d, ok, err := ch.Get(topology.DeadQueue(queue), true)
		if err != nil {
			t.Fatal(err)
		}
		if ok && (d.MessageId != "malformed" || d.Headers[protocol.DeadCodeHeader] != "INVALID_EVENT") {
			t.Fatalf("decode dead letter: %+v", d)
		}
		return ok
	})
	// Mandatory publishing must report an event with no destination.
	if _, err := publisher.Publish(ctx, v1.Event_EVENT_ITEM_DELETED, &v1.ItemDeletedEvent{}, WithErrorOnUnroutable()); !errors.Is(err, ErrUnroutable) {
		t.Fatalf("unroutable: %v", err)
	}

	// A consume-channel failure recovers without restarting the whole connection.
	if _, err := ch.QueueDelete(queue, false, false, false); err != nil {
		t.Fatal(err)
	}
	eventually(t, ctx, func() bool { return subscriber.State() == Recovering })
	eventually(t, ctx, func() bool { return subscriber.State() == Ready })
	publish("channel-restored")
	receive("channel-restored")
	// A lost AMQP connection restores all registrations.
	// Fault injection at the connection seam, not through subscription internals.
	generation, _, complete, err := publisher.life.begin()
	if err != nil {
		t.Fatal(err)
	}
	complete()
	_ = generation.session.Conn.Close()
	eventually(t, ctx, func() bool {
		return r.Stats().Reconnects > 0 && subscriber.State() == Ready && publisher.State() == Ready
	})
	publish("connection-restored")
	receive("connection-restored")
	// Trace context survives protobuf publication.
	traceID, _ := trace.TraceIDFromHex("00112233445566778899aabbccddeeff")
	spanID, _ := trace.SpanIDFromHex("0011223344556677")
	traceCtx := trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled}))
	if _, err := publisher.Publish(traceCtx, v1.Event_EVENT_ITEM_CREATED, &v1.ItemCreatedEvent{Id: "trace"}, WithMessageID("trace")); err != nil {
		t.Fatal(err)
	}
	traced := receive("trace")
	if traced.CorrelationID != traceID.String() || !strings.Contains(traced.Headers["traceparent"].(string), traceID.String()) {
		t.Fatal("trace propagation lost")
	}
	publish("drain")
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stopped := make(chan error, 1)
	go func() { stopped <- subscriber.Stop(ctx) }()
	eventually(t, ctx, func() bool { return subscriber.State() == Draining })
	select {
	case err := <-stopped:
		t.Fatalf("stop did not drain: %v", err)
	default:
	}
	releaseOnce.Do(func() { close(release) })
	receive("drain")
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	if subscriber.State() != Closed {
		t.Fatal("runtime not closed")
	}
	if _, err := publisher.Publish(ctx, v1.Event_EVENT_ITEM_CREATED, &v1.ItemCreatedEvent{}); err != nil {
		t.Fatalf("subscriber Stop affected publisher: %v", err)
	}
	if err := publisher.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := publisher.Publish(ctx, v1.Event_EVENT_ITEM_CREATED, &v1.ItemCreatedEvent{}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("closed runtime accepted publish: %v", err)
	}
	if err := subscriber.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if attempts["plain"] != 1 || attempts["panic"] != 1 || attempts["permanent"] != 1 || attempts["exhaust"] != 2 || attempts["retry"] != 2 || attempts["malformed"] != 0 {
		t.Fatalf("attempt counts: %v", attempts)
	}
}

func eventually(t *testing.T, ctx context.Context, check func() bool) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !check() {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func stableRawHandler(context.Context, []byte) error { return nil }

func TestConsumerGroupRegistration(t *testing.T) {
	r, err := New("amqp://localhost")
	if err != nil {
		t.Fatal(err)
	}
	s, _ := NewSubscriber(r)
	created, err := DefineEvent(v1.Event_EVENT_ITEM_CREATED, WithEventID("todo.created.v1"))
	if err != nil {
		t.Fatal(err)
	}
	binding, err := resolveEvent(created)
	if err != nil || binding.operation != "todo.created.v1" {
		t.Fatalf("override: %+v %v", binding, err)
	}
	original, _ := resolveEvent(v1.Event_EVENT_ITEM_CREATED)
	if original.operation != "kit.testing.v1.ItemCreatedEvent" {
		t.Fatalf("default event ID: %s", original.operation)
	}
	if _, err := DefineEvent(v1.Event_EVENT_ITEM_CREATED, WithEventID("")); err == nil {
		t.Fatal("empty override accepted")
	}
	p, err := NewPublisher(r, WithEvents(created))
	if err != nil || p == nil {
		t.Fatalf("publisher registration: %v", err)
	}
	calls := []string{}
	first := func(context.Context, *v1.ItemCreatedEvent) error { calls = append(calls, "created"); return nil }
	second := func(context.Context, *v1.ItemDeletedEvent) error { calls = append(calls, "deleted"); return nil }
	if err := s.Subscribe(first, created); err == nil {
		t.Fatal("anonymous handler accepted without explicit identity")
	}
	if err := s.Subscribe(first, created, WithSubscription("audit"), WithBindingKeys("tenant.*", "priority.#")); err != nil {
		t.Fatal(err)
	}
	if err := s.Subscribe(second, v1.Event_EVENT_ITEM_DELETED, WithSubscription("audit")); err != nil {
		t.Fatal(err)
	}
	if err := s.Subscribe(first, created, WithSubscription("audit")); err == nil {
		t.Fatal("duplicate handler accepted")
	}
	if err := s.SubscribeRaw(stableRawHandler, v1.Event_EVENT_ITEM_CREATED); err != nil {
		t.Fatal(err)
	}
	if err := s.SubscribeRaw(stableRawHandler, v1.Event_EVENT_ITEM_DELETED); err != nil {
		t.Fatalf("same handler must be allowed for distinct events: %v", err)
	}
	other, _ := DefineEvent(v1.Event_EVENT_ITEM_CREATED, WithEventID("another.event"))
	if err := s.Subscribe(first, other, WithSubscription("audit"), WithConcurrency(2, 16)); err != nil {
		t.Fatalf("distinct event queues must allow independent settings: %v", err)
	}
	if err := s.SubscribeRaw(nil, created, WithSubscription("nil")); err == nil {
		t.Fatal("nil handler accepted")
	}
	if err := s.SubscribeRaw(stableRawHandler, other, WithSubscription("empty-bindings"), WithBindingKeys()); err == nil {
		t.Fatal("empty bindings accepted")
	}
	if protocol.Queue("ns", "audit", "group") == protocol.Queue("ns", "search", "group") {
		t.Fatal("different events share a queue")
	}
}

func TestBrokerConsumerGroupsAndStartupOrder(t *testing.T) {
	url := os.Getenv("PUBSUB_TEST_AMQP_URL")
	if url == "" {
		t.Skip("set PUBSUB_TEST_AMQP_URL to a disposable RabbitMQ 4.2+ broker")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	ns := "groups_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	created, _ := DefineEvent(v1.Event_EVENT_ITEM_CREATED, WithEventID("todo.created.v1"))
	deleted, _ := DefineEvent(v1.Event_EVENT_ITEM_DELETED, WithEventID("todo.deleted.v1"))
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	var servers []kratosTransport.Server
	var auditSubscribers []*Subscriber
	defer func() {
		for _, server := range servers {
			_ = server.Stop(ctx)
		}
		for _, reg := range []struct{ event, group string }{{"todo.created.v1", "audit"}, {"todo.deleted.v1", "audit"}, {"todo.created.v1", "search"}} {
			queue := protocol.Queue(ns, reg.event, reg.group)
			for _, q := range []string{queue, topology.DeadQueue(queue), topology.RetryQueue(queue, 1)} {
				_, _ = ch.QueueDelete(q, false, false, false)
			}
		}
		for _, e := range []string{"todo.created.v1", "todo.deleted.v1"} {
			_ = ch.ExchangeDelete(protocol.Exchange(ns, e), false, false)
		}
	}()
	newRuntime := func() *Runtime {
		t.Helper()
		r, err := New(url)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	audit, search := make(chan Message, 32), make(chan Message, 32)
	var mu sync.Mutex
	attempts := make(map[string]int)
	addAudit := func(r *Runtime) *Subscriber {
		t.Helper()
		s, _ := NewSubscriber(r, WithNamespace(ns))
		servers = append(servers, s)
		auditSubscribers = append(auditSubscribers, s)
		handler := func(ctx context.Context, _ *v1.ItemCreatedEvent) error {
			m, _ := MessageFromContext(ctx)
			mu.Lock()
			attempts[m.ID]++
			count := attempts[m.ID]
			mu.Unlock()
			if m.ID == "retry" && count == 1 {
				return Retryable(errors.New("retry once"))
			}
			if m.ID == "dead" && m.Headers[protocol.DeadReasonHeader] == nil && count == 1 {
				return Permanent("TEST", "dead")
			}
			audit <- m
			return nil
		}
		options := []SubscriptionOption{WithSubscription("audit"), WithRetries(20 * time.Millisecond), WithBindingKeys("tenant.*")}
		if err := s.Subscribe(handler, created, options...); err != nil {
			t.Fatal(err)
		}
		if err := s.Subscribe(func(ctx context.Context, _ *v1.ItemDeletedEvent) error {
			m, _ := MessageFromContext(ctx)
			audit <- m
			return nil
		}, deleted, options...); err != nil {
			t.Fatal(err)
		}
		return s
	}
	first := newRuntime()
	producer := first
	publisher, err := NewPublisher(producer, WithEvents(created, deleted), WithNamespace(ns))
	if err != nil {
		t.Fatal(err)
	}
	servers = append(servers, publisher)
	if err := publisher.Start(ctx); err != nil {
		t.Fatal(err)
	}
	subscriber := addAudit(first)
	if err := subscriber.Start(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		r := newRuntime()
		s := addAudit(r)
		if err := s.Start(ctx); err != nil {
			t.Fatal(err)
		}
	}
	searchRuntime := newRuntime()
	searchSubscriber, _ := NewSubscriber(searchRuntime, WithNamespace(ns))
	servers = append(servers, searchSubscriber)
	if err := searchSubscriber.Subscribe(func(ctx context.Context, _ *v1.ItemCreatedEvent) error {
		m, _ := MessageFromContext(ctx)
		search <- m
		return nil
	}, created, WithSubscription("search"), WithRetries(20*time.Millisecond), WithBindingKeys("tenant.*", "tenant.#")); err != nil {
		t.Fatal(err)
	}
	if err := searchSubscriber.Start(ctx); err != nil {
		t.Fatal(err)
	}
	receive := func(c <-chan Message, id string) Message {
		t.Helper()
		select {
		case m := <-c:
			if m.ID != id {
				t.Fatalf("got %s, want %s", m.ID, id)
			}
			return m
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return Message{}
		}
	}
	publish := func(id string) {
		t.Helper()
		if _, err := publisher.Publish(ctx, created, &v1.ItemCreatedEvent{}, WithMessageID(id), WithRoutingKey("tenant.one"), WithErrorOnUnroutable()); err != nil {
			t.Fatal(err)
		}
	}
	publish("retry")
	if m := receive(audit, "retry"); m.Attempt != 1 {
		t.Fatalf("retry attempt: %d", m.Attempt)
	}
	receive(search, "retry")
	// All three replicas compete for one audit queue; overlapping bindings still
	// yield one search delivery. Subsequent IDs detect accidental extra deliveries.
	for _, id := range []string{"one", "two", "three"} {
		publish(id)
		receive(audit, id)
		receive(search, id)
	}
	if _, err := publisher.Publish(ctx, deleted, &v1.ItemDeletedEvent{}, WithMessageID("deleted"), WithRoutingKey("tenant.one")); err != nil {
		t.Fatal(err)
	}
	receive(audit, "deleted")
	for _, event := range []string{"todo.created.v1", "todo.deleted.v1"} {
		q, err := ch.QueueInspect(protocol.Queue(ns, event, "audit"))
		if err != nil || q.Consumers != 3 {
			t.Fatalf("event queue %s: %+v %v", event, q, err)
		}
	}
	for _, opts := range [][]PublishOption{{WithRoutingKey("unmatched")}, {WithRoutingKey("unmatched"), WithErrorOnUnroutable()}} {
		_, err := publisher.Publish(ctx, created, &v1.ItemCreatedEvent{}, opts...)
		if len(opts) == 1 && err != nil || len(opts) == 2 && !errors.Is(err, ErrUnroutable) {
			t.Fatalf("unroutable option: %v", err)
		}
	}
	publish("dead")
	receive(search, "dead")
	var dead amqp.Delivery
	eventually(t, ctx, func() bool {
		d, ok, err := ch.Get(topology.DeadQueue(protocol.Queue(ns, "todo.created.v1", "audit")), false)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			dead = d
		}
		return ok
	})
	message, err := protocol.Decode(dead)
	if err != nil {
		t.Fatal(err)
	}
	if err := subscriber.Replay(ctx, "audit", message); err != nil {
		t.Fatal(err)
	}
	if err := dead.Ack(false); err != nil {
		t.Fatal(err)
	}
	if m := receive(audit, "dead"); m.Attempt != 0 {
		t.Fatalf("replay attempt: %d", m.Attempt)
	}
	// Offline subscriptions retain messages and are restored by a new replica.
	for _, sub := range auditSubscribers {
		if err := sub.Stop(ctx); err != nil {
			t.Fatal(err)
		}
	}
	publish("offline")
	receive(search, "offline")
	replacement := newRuntime()
	replacementSubscriber := addAudit(replacement)
	if err := replacementSubscriber.Start(ctx); err != nil {
		t.Fatal(err)
	}
	receive(audit, "offline")
	if len(audit) != 0 || len(search) != 0 {
		t.Fatal("duplicate delivery across replicas or replay broadcast")
	}
	mu.Lock()
	defer mu.Unlock()
	if attempts["retry"] != 2 || attempts["one"] != 1 || attempts["dead"] != 2 {
		t.Fatalf("attempts: %v", attempts)
	}
}

func TestRuntimeOptions(t *testing.T) {
	for _, tc := range []struct {
		name, url string
		opts      []Option
	}{
		{name: "missing URL"},
		{name: "nil option", url: "amqp://localhost", opts: []Option{nil}},
		{name: "concurrency", url: "amqp://localhost", opts: []Option{WithPublishConcurrency(33)}},
		{name: "tracing", url: "amqp://localhost", opts: []Option{WithTracing(nil)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if r, err := New(tc.url, tc.opts...); err == nil {
				_ = r
				t.Fatal("invalid configuration accepted")
			}
		})
	}
	r, err := New("amqp://localhost")
	if err != nil {
		t.Fatal(err)
	}
	for _, option := range []PublisherOption{nil, WithNamespace("invalid.namespace"), WithPublishTimeout(-time.Second), WithShutdownTimeout(0)} {
		if _, err := NewPublisher(r, option); err == nil {
			t.Fatal("invalid publisher option accepted")
		}
	}
	for _, option := range []SubscriberOption{nil, WithNamespace("invalid.namespace"), WithShutdownTimeout(-time.Second), WithTransferTimeout(-time.Second), WithSubscriberMiddleware(nil)} {
		if _, err := NewSubscriber(r, option); err == nil {
			t.Fatal("invalid subscriber option accepted")
		}
	}
	// Reused middleware options must own a snapshot, not the caller's slice.
	middleware := []Middleware{func(next Handler) Handler { return next }}
	option := WithSubscriberMiddleware(middleware...)
	middleware[0] = nil
	for i := 0; i < 2; i++ {
		s, err := NewSubscriber(r, option)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.SubscribeRaw(stableRawHandler, v1.Event_EVENT_ITEM_CREATED); err != nil {
			t.Fatal(err)
		}
	}
	p, err := NewPublisher(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if p.State() != Closed {
		t.Fatal("Stop before Start did not close object")
	}
	if err := p.Start(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("start after stop: %v", err)
	}
	if _, err := NewPublisher(r); err != nil {
		t.Fatal("new object could not reuse Runtime")
	}
}

func TestBrokerModuleOwnershipAndShutdown(t *testing.T) {
	url := os.Getenv("PUBSUB_TEST_AMQP_URL")
	if url == "" {
		t.Skip("set PUBSUB_TEST_AMQP_URL to a disposable RabbitMQ 4.2+ broker")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	namespace := "ownership_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	r, err := New(url)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	event := v1.Event_EVENT_ITEM_CREATED
	eventID := "kit.testing.v1.ItemCreatedEvent"
	var servers []kratosTransport.Server
	defer func() {
		for _, server := range servers {
			_ = server.Stop(ctx)
		}
		for _, ns := range []string{namespace + "_a", namespace + "_b"} {
			q := protocol.Queue(ns, eventID, "same-handler")
			for _, queue := range []string{q, topology.DeadQueue(q)} {
				_, _ = ch.QueueDelete(queue, false, false, false)
			}
			_ = ch.ExchangeDelete(protocol.Exchange(ns, eventID), false, false)
		}
	}()
	middlewareCalled := make(chan string, 4)
	aDelivered, bDelivered := make(chan string, 4), make(chan string, 4)
	blocked := make(chan struct{})
	// Construction order is irrelevant. Startup order is explicitly owned by
	// the application; the subscribers must not implicitly start publishers.
	subscriberA, err := NewSubscriber(r, WithNamespace(namespace+"_a"), WithShutdownTimeout(30*time.Millisecond), WithSubscriberMiddleware(func(next Handler) Handler {
		return func(ctx context.Context, m Message) error { middlewareCalled <- m.ID; return next(ctx, m) }
	}))
	if err != nil {
		t.Fatal(err)
	}
	subscriberB, err := NewSubscriber(r, WithNamespace(namespace+"_b"))
	if err != nil {
		t.Fatal(err)
	}
	if err := subscriberA.Subscribe(func(ctx context.Context, e *v1.ItemCreatedEvent) error {
		if e.Id == "blocked" {
			close(blocked)
			<-ctx.Done()
			return ctx.Err()
		}
		aDelivered <- e.Id
		return nil
	}, event, WithSubscription("same-handler"), WithRetries()); err != nil {
		t.Fatal(err)
	}
	if err := subscriberB.Subscribe(func(_ context.Context, e *v1.ItemCreatedEvent) error { bDelivered <- e.Id; return nil }, event, WithSubscription("same-handler"), WithRetries()); err != nil {
		t.Fatal(err)
	}
	publisherA, err := NewPublisher(r, WithNamespace(namespace+"_a"), WithEvents(event), WithPublishTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	publisherB, err := NewPublisher(r, WithNamespace(namespace+"_b"), WithEvents(event))
	if err != nil {
		t.Fatal(err)
	}
	emptyPublisher, err := NewPublisher(r, WithNamespace(namespace+"_lazy"))
	if err != nil {
		t.Fatal(err)
	}
	servers = []kratosTransport.Server{publisherA, publisherB, emptyPublisher, subscriberA, subscriberB}
	for _, server := range servers {
		if err := server.Start(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := publisherA.Register(event); err == nil {
		t.Fatal("event registration accepted after Start")
	}
	if err := subscriberA.SubscribeRaw(stableRawHandler, event); err == nil {
		t.Fatal("subscription accepted after Start")
	}
	if _, err := emptyPublisher.Publish(ctx, event, &v1.ItemCreatedEvent{}, WithErrorOnUnroutable()); !errors.Is(err, ErrUnroutable) {
		t.Fatalf("lazy declaration: %v", err)
	}
	for i, p := range []*Publisher{publisherA, publisherB} {
		id := []string{"a", "b"}[i]
		if _, err := p.Publish(ctx, event, &v1.ItemCreatedEvent{Id: id}, WithMessageID(id)); err != nil {
			t.Fatal(err)
		}
	}
	_ = ch.ExchangeDelete(protocol.Exchange(namespace+"_lazy", eventID), false, false)
	receive := func(c <-chan string, expected string) {
		t.Helper()
		select {
		case got := <-c:
			if got != expected {
				t.Fatalf("got %q, want %q", got, expected)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	receive(aDelivered, "a")
	receive(bDelivered, "b")
	receive(middlewareCalled, "a")
	if len(middlewareCalled) != 0 {
		t.Fatal("subscriber middleware leaked to another subscriber")
	}
	if publisherA.Stats().Published != 1 || publisherB.Stats().Published != 1 || subscriberA.Stats().Published != 0 {
		t.Fatal("module publish statistics are not isolated")
	}
	if _, err := publisherA.Publish(ctx, event, &v1.ItemCreatedEvent{Id: "blocked"}, WithMessageID("blocked")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-blocked:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := subscriberA.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("subscriber drain deadline: %v", err)
	}
	if subscriberA.State() != Closed {
		t.Fatal("runtime did not close after subscriber timeout")
	}
	eventually(t, ctx, func() bool {
		d, ok, err := ch.Get(protocol.Queue(namespace+"_a", eventID, "same-handler"), true)
		if err != nil {
			t.Fatal(err)
		}
		if ok && (d.MessageId != "blocked" || !d.Redelivered) {
			t.Fatalf("unexpected released message: %+v", d)
		}
		return ok
	})
}

func TestBrokerStartFailureStopRaceAndRuntimeReuse(t *testing.T) {
	url := os.Getenv("PUBSUB_TEST_AMQP_URL")
	if url == "" {
		t.Skip("set PUBSUB_TEST_AMQP_URL to a disposable RabbitMQ 4.2+ broker")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ns := "lifecycle_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	r, err := New(url)
	if err != nil {
		t.Fatal(err)
	}
	event := v1.Event_EVENT_ITEM_CREATED
	eventID := "kit.testing.v1.ItemCreatedEvent"
	p, err := NewPublisher(r, WithNamespace(ns), WithEvents(event))
	if err != nil {
		t.Fatal(err)
	}
	defer p.Stop(ctx)
	if err := p.Start(ctx); err != nil {
		t.Fatal(err)
	}
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	defer func() {
		for _, id := range []string{"deadline", "stop-race", "conflict", "reused"} {
			namespace := ns + "_missing"
			if id == "conflict" || id == "reused" {
				namespace = ns
			}
			q := protocol.Queue(namespace, eventID, id)
			_, _ = ch.QueueDelete(q, false, false, false)
			_, _ = ch.QueueDelete(topology.DeadQueue(q), false, false, false)
		}
		_ = ch.ExchangeDelete(protocol.Exchange(ns, eventID), false, false)
	}()
	makeWaiting := func(id string) *Subscriber {
		t.Helper()
		s, err := NewSubscriber(r, WithNamespace(ns+"_missing"))
		if err != nil {
			t.Fatal(err)
		}
		if err := s.SubscribeRaw(stableRawHandler, event, WithSubscription(id), WithRetries()); err != nil {
			t.Fatal(err)
		}
		return s
	}
	failed := makeWaiting("deadline")
	deadline, done := context.WithTimeout(ctx, 500*time.Millisecond)
	err = failed.Start(deadline)
	done()
	if !errors.Is(err, context.DeadlineExceeded) || failed.State() != Closed || failed.LastError() == nil {
		t.Fatalf("missing exchange: %s %v", failed.State(), err)
	}
	if err := failed.Start(ctx); err == nil {
		t.Fatal("failed object restarted")
	}
	if err := failed.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	waiting := makeWaiting("stop-race")
	started := make(chan error, 1)
	go func() { started <- waiting.Start(ctx) }()
	eventually(t, ctx, func() bool { return waiting.State() != Created })
	// Concurrent stops must release the usage exactly once.
	stopped := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() { stopped <- waiting.Stop(ctx) }()
	}
	for i := 0; i < 2; i++ {
		if err := <-stopped; err != nil {
			t.Fatal(err)
		}
	}
	if err := <-started; err == nil || waiting.State() != Closed {
		t.Fatalf("Stop failed to interrupt Start: %v", err)
	}
	if p.State() != Ready {
		t.Fatal("failed startup/Stop closed another object's connection")
	}
	if _, err := p.Publish(ctx, event, &v1.ItemCreatedEvent{}); err != nil {
		t.Fatal(err)
	}
	// An incompatible declaration is terminal for only that subscriber.
	conflictQueue := protocol.Queue(ns, eventID, "conflict")
	if _, err := ch.QueueDeclare(conflictQueue, true, false, false, false, amqp.Table{"x-queue-type": "classic"}); err != nil {
		t.Fatal(err)
	}
	conflict, _ := NewSubscriber(r, WithNamespace(ns))
	if err := conflict.SubscribeRaw(stableRawHandler, event, WithSubscription("conflict"), WithRetries()); err != nil {
		t.Fatal(err)
	}
	if err := conflict.Start(ctx); err == nil || conflict.State() != Closed {
		t.Fatalf("conflict startup: %v", err)
	}
	if p.State() != Ready {
		t.Fatal("declaration conflict closed shared connection")
	}
	if err := p.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	// No active lease remains. A newly constructed publisher reopens the Runtime.
	next, _ := NewPublisher(r, WithNamespace(ns), WithEvents(event))
	defer next.Stop(ctx)
	if err := next.Start(ctx); err != nil {
		t.Fatal(err)
	}
	delivered := make(chan struct{}, 1)
	replacement, _ := NewSubscriber(r, WithNamespace(ns))
	defer replacement.Stop(ctx)
	if err := replacement.Subscribe(func(context.Context, *v1.ItemCreatedEvent) error { delivered <- struct{}{}; return nil }, event, WithSubscription("reused"), WithRetries()); err != nil {
		t.Fatal(err)
	}
	if err := replacement.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := next.Publish(ctx, event, &v1.ItemCreatedEvent{}, WithErrorOnUnroutable()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-delivered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if failed.State() != Closed || waiting.State() != Closed || conflict.State() != Closed || p.State() != Closed {
		t.Fatal("a stopped object was resurrected")
	}
}

func TestBrokerPublisherDrainsOnlyOwnCalls(t *testing.T) {
	brokerURL := os.Getenv("PUBSUB_TEST_AMQP_URL")
	if brokerURL == "" {
		t.Skip("set PUBSUB_TEST_AMQP_URL to a disposable RabbitMQ 4.2+ broker")
	}
	address, err := url.Parse(brokerURL)
	if err != nil {
		t.Fatal(err)
	}
	if address.Scheme != "amqp" {
		t.Skip("the confirm-gating proxy requires plain AMQP")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	upstreamAddress := address.Host
	if address.Port() == "" {
		upstreamAddress = net.JoinHostPort(address.Hostname(), "5672")
	}
	address.Host = listener.Addr().String()
	type replyGate struct{ release chan struct{} }
	var gate atomic.Pointer[replyGate]
	observed := make(chan struct{}, 1)
	unblock := func() {
		if active := gate.Swap(nil); active != nil {
			close(active.release)
		}
	}
	defer unblock()
	proxyDone := make(chan struct{})
	proxyErrors := make(chan error, 1)
	go func() {
		defer close(proxyDone)
		client, err := listener.Accept()
		if err != nil {
			proxyErrors <- err
			return
		}
		defer client.Close()
		upstream, err := (&net.Dialer{}).DialContext(ctx, "tcp", upstreamAddress)
		if err != nil {
			proxyErrors <- err
			return
		}
		defer upstream.Close()
		stop := context.AfterFunc(ctx, func() { _ = client.Close(); _ = upstream.Close() })
		defer stop()
		copied := make(chan struct{})
		go func() { _, _ = io.Copy(upstream, client); _ = upstream.Close(); close(copied) }()
		defer func() { _ = client.Close(); _ = upstream.Close(); <-copied }()
		buffer := make([]byte, 32768)
		for {
			n, err := upstream.Read(buffer)
			if n > 0 {
				if active := gate.Load(); active != nil {
					select {
					case observed <- struct{}{}:
					default:
					}
					select {
					case <-active.release:
					case <-ctx.Done():
						return
					}
				}
				if _, err := client.Write(buffer[:n]); err != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()
	ns := "drain_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	r, err := New(address.String())
	if err != nil {
		t.Fatal(err)
	}
	event := v1.Event_EVENT_ITEM_CREATED
	var publishers []*Publisher
	// This cleanup unblocks network traffic before stopping any publisher.
	defer func() {
		unblock()
		for _, p := range publishers {
			_ = p.Stop(ctx)
		}
		_ = listener.Close()
		cancel()
		<-proxyDone
		conn, err := amqp.Dial(brokerURL)
		if err == nil {
			defer conn.Close()
			ch, err := conn.Channel()
			if err == nil {
				defer ch.Close()
				_ = ch.ExchangeDelete(protocol.Exchange(ns, "kit.testing.v1.ItemCreatedEvent"), false, false)
			}
		}
	}()
	for i := 0; i < 3; i++ {
		p, err := NewPublisher(r, WithNamespace(ns), WithEvents(event))
		if err != nil {
			t.Fatal(err)
		}
		publishers = append(publishers, p)
		if err := p.Start(ctx); err != nil {
			t.Fatal(err)
		}
	}
	gate.Store(&replyGate{release: make(chan struct{})})
	sent := make(chan error, 1)
	go func() { _, err := publishers[0].Publish(ctx, event, &v1.ItemCreatedEvent{}); sent <- err }()
	select {
	case <-observed:
	case err := <-proxyErrors:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	short, stop := context.WithTimeout(ctx, time.Second)
	err = publishers[1].Stop(short)
	stop()
	if err != nil {
		t.Fatalf("idle publisher waited for another publisher's send: %v", err)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- publishers[0].Stop(ctx) }()
	eventually(t, ctx, func() bool { return publishers[0].State() == Draining })
	select {
	case err := <-stopped:
		t.Fatalf("Stop returned before own confirm: %v", err)
	default:
	}
	if _, err := publishers[0].Publish(ctx, event, &v1.ItemCreatedEvent{}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("publish admitted during drain: %v", err)
	}
	unblock()
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	if publishers[2].State() != Ready {
		t.Fatal("peer publisher stopped")
	}
	if _, err := publishers[2].Publish(ctx, event, &v1.ItemCreatedEvent{}); err != nil {
		t.Fatal(err)
	}
	// A peer must also be able to stop while a channel-open/setup response is
	// withheld. The canceled setup may never activate the stopped object later.
	gate.Store(&replyGate{release: make(chan struct{})})
	fourth, err := NewPublisher(r, WithNamespace(ns), WithEvents(event))
	if err != nil {
		t.Fatal(err)
	}
	publishers = append(publishers, fourth)
	startup := make(chan error, 1)
	go func() { startup <- fourth.Start(ctx) }()
	select {
	case <-observed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stopCtx, stopSetup := context.WithTimeout(ctx, time.Second)
	err = fourth.Stop(stopCtx)
	stopSetup()
	if err != nil {
		t.Fatalf("Stop could not interrupt stalled setup: %v", err)
	}
	if err := <-startup; err == nil || fourth.State() != Closed {
		t.Fatalf("canceled startup: %v", err)
	}
	unblock()
	if _, err := publishers[2].Publish(ctx, event, &v1.ItemCreatedEvent{}); err != nil {
		t.Fatalf("setup cancellation affected peer: %v", err)
	}
}

func TestBrokerTransactionalPublishing(t *testing.T) {
	dsn, url := os.Getenv("PUBSUB_TEST_MYSQL_DSN"), os.Getenv("PUBSUB_TEST_AMQP_URL")
	if dsn == "" || url == "" {
		t.Skip("requires disposable MySQL and RabbitMQ instances")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := gorm.Open(mysql.Open(dsn))
	check(err)
	pool, err := db.DB()
	check(err)
	defer pool.Close()
	tx, err := gormtx.New(db)
	check(err)
	check(outbox.Migrate(ctx, tx))
	check(idem.Migrate(ctx, tx))
	check(db.Exec("CREATE TABLE IF NOT EXISTS kit_items (id VARCHAR(64) PRIMARY KEY) ENGINE=InnoDB").Error)

	runtime, err := New(url)
	check(err)
	name := "tx_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	event := v1.Event_EVENT_ITEM_CREATED
	publisher, err := NewPublisher(runtime, WithNamespace(name), WithDestinationName(name), WithOutbox(tx, outbox.WithMaxFailures(2)))
	check(err)
	defer publisher.Stop(context.Background())
	other, err := NewPublisher(runtime, WithDestinationName(name+"_other"), WithOutbox(tx, outbox.WithWriteOnly()))
	check(err)
	defer other.Stop(context.Background())
	payload := &v1.ItemCreatedEvent{Id: name}
	if _, err := publisher.Append(ctx, event, payload); !errors.Is(err, ErrTransactionRequired) {
		t.Fatal(err)
	}
	write := func(ctx context.Context) error {
		if err := tx.DB(ctx).Exec("INSERT INTO kit_items(id) VALUES (?)", name).Error; err != nil {
			return err
		}
		_, err := publisher.Append(ctx, event, payload, WithMessageID(name), WithRoutingKey("items.created"), WithErrorOnUnroutable())
		return err
	}
	err = tx.ExecTx(ctx, func(ctx context.Context) error {
		if err := write(ctx); err != nil {
			return err
		}
		_ = tx.ExecTx(ctx, func(context.Context) error { return errors.New("inner failure") })
		return nil
	})
	if !errors.Is(err, transaction.ErrRollbackOnly) {
		t.Fatal(err)
	}
	req := idem.Request{ID: idem.NewRequestID(), Operation: "Create", Fingerprint: name}
	executor := idem.SQL(tx)
	for _, want := range []bool{false, true} {
		_, replayed, err := idem.Do(idem.WithRequest(ctx, req), executor, func(ctx context.Context) (struct{}, error) { return struct{}{}, write(ctx) })
		check(err)
		if replayed != want {
			t.Fatalf("replayed=%v, want %v", replayed, want)
		}
	}
	check(tx.ExecTx(ctx, func(ctx context.Context) error {
		_, err := other.Append(ctx, event, payload, WithMessageID(name+"_other"))
		return err
	}))
	// An expired processing lease must be reclaimed by the matching relay only.
	check(db.Exec("UPDATE outbox_messages SET status=1,attempt_count=1,locked_until=UTC_TIMESTAMP(3) WHERE message_id=?", name).Error)
	conn, err := amqp.Dial(url)
	check(err)
	defer conn.Close()
	ch, err := conn.Channel()
	check(err)
	defer ch.Close()
	exchange := protocol.Exchange(name, "kit.testing.v1.ItemCreatedEvent")
	check(ch.ExchangeDeclare(exchange, "topic", true, false, false, false, nil))
	defer ch.ExchangeDelete(exchange, false, false)
	queue, err := ch.QueueDeclare("", false, true, true, false, nil)
	check(err)
	check(ch.QueueBind(queue.Name, "items.created", exchange, false, nil))
	check(publisher.Start(ctx))
	eventually(t, ctx, func() bool { return publisher.State() == Ready })
	check(other.Start(ctx))
	eventually(t, ctx, func() bool { return other.State() == Ready })
	// A relay start failure must release only the new Publisher's lease.
	failed, err := NewPublisher(runtime, WithOutbox(tx, outbox.WithWriteOnly()))
	check(err)
	check(failed.box.Start(ctx))
	if err := failed.Start(ctx); !errors.Is(err, outbox.ErrAlreadyRunning) || failed.State() != Closed {
		t.Fatalf("relay start rollback: %v, %s", err, failed.State())
	}
	check(failed.Stop(ctx))
	runtime.mu.Lock()
	users := runtime.users
	runtime.mu.Unlock()
	if users != 2 || publisher.State() != Ready || other.State() != Ready {
		t.Fatalf("unexpected lease count or peer state: %d %s %s", users, publisher.State(), other.State())
	}
	if _, err := other.Publish(ctx, event, payload); err != nil {
		t.Fatalf("write-only outbox blocked direct publish: %v", err)
	}
	check(tx.ExecTx(ctx, func(ctx context.Context) error {
		if _, err := publisher.Append(ctx, event, payload, WithMessageID(name+"_ignore")); err != nil {
			return err
		}
		_, err := publisher.Append(ctx, event, payload, WithMessageID(name+"_strict"), WithErrorOnUnroutable())
		return err
	}))
	eventually(t, ctx, func() bool {
		msg, ok, err := ch.Get(queue.Name, true)
		check(err)
		if ok && msg.MessageId != name {
			t.Fatalf("unexpected message %q", msg.MessageId)
		}
		return ok
	})
	status := func(id string, want outbox.Status, attempts int) bool {
		var count int
		check(pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM outbox_messages WHERE message_id=? AND status=? AND attempt_count=?", name+id, want, attempts).Scan(&count))
		return count == 1
	}
	eventually(t, ctx, func() bool {
		return status("", outbox.StatusDelivered, 2) && status("_ignore", outbox.StatusDelivered, 1) && status("_strict", outbox.StatusDead, 2)
	})
	if !status("_other", outbox.StatusPending, 0) {
		t.Fatal("claimed another destination")
	}
	g, _, complete, err := publisher.life.begin()
	check(err)
	complete()
	check(g.session.Conn.Close())
	eventually(t, ctx, func() bool { return publisher.State() == Recovering })
	check(tx.ExecTx(ctx, func(ctx context.Context) error {
		_, err := publisher.Append(ctx, event, payload, WithMessageID(name+"_recover"), WithRoutingKey("items.created"), WithErrorOnUnroutable())
		return err
	}))
	eventually(t, ctx, func() bool {
		return publisher.State() == Ready && other.State() == Ready && status("_recover", outbox.StatusDelivered, 1)
	})
	check(publisher.Stop(ctx))
	check(tx.ExecTx(ctx, func(ctx context.Context) error {
		_, err := publisher.Append(ctx, event, payload, WithMessageID(name+"_after"))
		return err
	}))
	offlineRuntime, err := New("amqp://127.0.0.1:1")
	check(err)
	offline, err := NewPublisher(offlineRuntime, WithDestinationName(name), WithOutbox(tx))
	check(err)
	defer offline.Stop(context.Background())
	check(offline.Start(ctx))
	eventually(t, ctx, func() bool { return offline.LastError() != nil })
	if _, err := offline.Publish(ctx, event, payload); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	check(tx.ExecTx(ctx, func(ctx context.Context) error {
		_, err := offline.Append(ctx, event, payload, WithMessageID(name+"_offline"))
		return err
	}))
	check(offline.Stop(ctx))
	if !status("_offline", outbox.StatusPending, 0) {
		t.Fatal("offline relay claimed a message")
	}
	if !status("_after", outbox.StatusPending, 0) {
		t.Fatal("post-stop append failed")
	}
}

// Pause between Claim and AMQP admission to exercise the shutdown handoff.
type pausedDelivery struct {
	amqpDelivery
	entered, release chan struct{}
}

func (d pausedDelivery) Deliver(ctx context.Context, m outbox.Message) error {
	select {
	case d.entered <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-d.release:
		return d.amqpDelivery.Deliver(ctx, m)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestBrokerStopDuringMiddlewareAndClaim(t *testing.T) {
	dsn, url := os.Getenv("PUBSUB_TEST_MYSQL_DSN"), os.Getenv("PUBSUB_TEST_AMQP_URL")
	if dsn == "" || url == "" {
		t.Skip("requires disposable MySQL and RabbitMQ instances")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := gorm.Open(mysql.Open(dsn))
	check(err)
	pool, err := db.DB()
	check(err)
	defer pool.Close()
	tx, err := gormtx.New(db)
	check(err)
	check(outbox.Migrate(ctx, tx))
	r, err := New(url)
	check(err)
	ns := "stop_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	event := v1.Event_EVENT_ITEM_CREATED
	payload := &v1.ItemCreatedEvent{Id: ns}
	entered, release := make(chan struct{}), make(chan struct{})
	var direct atomic.Int32
	p, err := NewPublisher(r, WithNamespace(ns), WithEvents(event), WithPublisherMiddleware(func(next PublishHandler) PublishHandler {
		return func(ctx context.Context, m Publication) error {
			if !m.Transactional() {
				if direct.Add(1) > 1 {
					return errors.New("new publish reached middleware during drain")
				}
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return next(ctx, m)
		}
	}))
	check(err)
	gate := pausedDelivery{amqpDelivery{p}, make(chan struct{}), make(chan struct{})}
	p.box, err = outbox.New(tx, outbox.Route{Transport: "amqp", Destination: ns}, gate, outbox.WithFallbackInterval(50*time.Millisecond))
	check(err)
	defer p.Stop(ctx)
	check(p.Start(ctx))
	if err := p.Start(ctx); !errors.Is(err, ErrAlreadyStarted) {
		t.Fatal(err)
	}
	eventually(t, ctx, func() bool { return p.State() == Ready })
	conn, err := amqp.Dial(url)
	check(err)
	defer conn.Close()
	ch, err := conn.Channel()
	check(err)
	defer ch.Close()
	ex := protocol.Exchange(ns, "kit.testing.v1.ItemCreatedEvent")
	defer ch.ExchangeDelete(ex, false, false)
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	check(err)
	check(ch.QueueBind(q.Name, "#", ex, false, nil))
	appendEvent := func(id string) error {
		return tx.ExecTx(ctx, func(ctx context.Context) error {
			_, err := p.Append(ctx, event, payload, WithMessageID(ns+id), WithErrorOnUnroutable())
			return err
		})
	}
	check(appendEvent("_claimed"))
	select {
	case <-gate.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	sent := make(chan error, 1)
	go func() {
		_, err := p.Publish(ctx, event, payload, WithMessageID(ns+"_direct"), WithErrorOnUnroutable())
		sent <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stopped := make(chan error, 1)
	go func() { stopped <- p.Stop(ctx) }()
	eventually(t, ctx, func() bool { return p.State() == Draining })
	short, quit := context.WithTimeout(ctx, 25*time.Millisecond)
	defer quit()
	if err := p.Stop(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second stop: %v", err)
	}
	if _, err := p.Publish(ctx, event, payload); !errors.Is(err, ErrUnavailable) || direct.Load() != 1 {
		t.Fatalf("admission: %v", err)
	}
	check(appendEvent("_later"))
	close(gate.release)
	status := func(id string, want outbox.Status) bool {
		var got outbox.Status
		check(pool.QueryRowContext(ctx, "SELECT status FROM outbox_messages WHERE message_id=?", ns+id).Scan(&got))
		return got == want
	}
	eventually(t, ctx, func() bool { return status("_claimed", outbox.StatusDelivered) })
	if p.State() != Draining {
		t.Fatal("stopped before middleware returned")
	}
	close(release)
	check(<-sent)
	check(<-stopped)
	check(p.Stop(ctx))
	if p.State() != Closed || !status("_later", outbox.StatusPending) {
		t.Fatal("unexpected state after drain")
	}
	for _, id := range []string{"_claimed", "_direct"} {
		m, ok, err := ch.Get(q.Name, true)
		check(err)
		if !ok || m.MessageId != ns+id {
			t.Fatalf("expected %s, got %s", id, m.MessageId)
		}
	}

	// Interrupt the next owner after Claim. Leave locked_until untouched so
	// recovery has to wait for the actual MySQL lease to expire.
	interrupted, err := NewPublisher(r, WithNamespace(ns), WithShutdownTimeout(50*time.Millisecond))
	check(err)
	defer interrupted.Stop(ctx)
	paused := pausedDelivery{amqpDelivery{interrupted}, make(chan struct{}), make(chan struct{})}
	cfg := outbox.DefaultConfig()
	cfg.Worker.StoreTimeout = 400 * time.Millisecond
	cfg.Worker.DeliveryTimeout = time.Second
	cfg.Worker.LeaseDuration = 2 * time.Second
	cfg.Worker.FallbackInterval = 50 * time.Millisecond
	interrupted.box, err = outbox.New(tx, outbox.Route{Transport: "amqp", Destination: ns}, paused, outbox.WithConfig(cfg))
	check(err)
	check(interrupted.Start(ctx))
	select {
	case <-paused.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := interrupted.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) || !status("_later", outbox.StatusProcessing) {
		t.Fatalf("expected timed-out delivery with an outstanding lease, got %v", err)
	}
	replacement, err := NewPublisher(r, WithNamespace(ns), WithDestinationName(ns), WithOutbox(tx, outbox.WithRelayOnly()))
	check(err)
	defer replacement.Stop(ctx)
	check(replacement.Start(ctx))
	eventually(t, ctx, func() bool { return status("_later", outbox.StatusDelivered) })
	var attempts, failures int
	check(pool.QueryRowContext(ctx, "SELECT attempt_count, failure_count FROM outbox_messages WHERE message_id=?", ns+"_later").Scan(&attempts, &failures))
	m, ok, err := ch.Get(q.Name, true)
	check(err)
	if attempts != 2 || failures != 0 || !ok || m.MessageId != ns+"_later" {
		t.Fatalf("recovery: attempts=%d failures=%d message=%q", attempts, failures, m.MessageId)
	}
}

func TestBrokerPublisherShutdownTimeout(t *testing.T) {
	url := os.Getenv("PUBSUB_TEST_AMQP_URL")
	if url == "" {
		t.Skip("requires RabbitMQ")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r, err := New(url)
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	p, err := NewPublisher(r, WithShutdownTimeout(50*time.Millisecond), WithPublisherMiddleware(func(next PublishHandler) PublishHandler {
		return func(ctx context.Context, m Publication) error {
			close(entered)
			<-release
			return next(ctx, m)
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Start(ctx); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := p.Publish(ctx, v1.Event_EVENT_ITEM_CREATED, &v1.ItemCreatedEvent{}); done <- err }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	err = p.Stop(ctx)
	close(release)
	if !errors.Is(err, context.DeadlineExceeded) || p.State() != Closed || ctx.Err() != nil {
		t.Fatalf("shutdown: %v %s", err, p.State())
	}
	if err := <-done; err == nil {
		t.Fatal("late publication succeeded")
	}
	if !errors.Is(p.Stop(ctx), context.DeadlineExceeded) {
		t.Fatal("lost stop result")
	}
}
