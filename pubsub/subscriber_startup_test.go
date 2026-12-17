package pubsub

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	v1 "github.com/lwbio/kit/internal/testpb"
	"github.com/lwbio/kit/pubsub/internal/protocol"
	"github.com/lwbio/kit/pubsub/internal/topology"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Exercise real QueueBind failures before the publisher declares its exchange.
func TestBrokerSubscriberInitialBindingRetry(t *testing.T) {
	broker := os.Getenv("PUBSUB_TEST_AMQP_URL")
	if broker == "" {
		t.Skip("set PUBSUB_TEST_AMQP_URL to a disposable RabbitMQ 4.2+ broker")
	}
	for _, action := range []string{"publisher arrives", "cancel", "stop"} {
		t.Run(action, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			ns := "initial_" + strings.ReplaceAll(uuid.NewString(), "-", "")
			r, err := New(broker)
			if err != nil {
				t.Fatal(err)
			}
			sub, err := NewSubscriber(r, WithNamespace(ns))
			if err != nil {
				t.Fatal(err)
			}
			received := make(chan struct{}, 1)
			if err := sub.Subscribe(func(context.Context, *v1.ItemCreatedEvent) error {
				select {
				case received <- struct{}{}:
				default:
				}
				return nil
			}, v1.Event_EVENT_ITEM_CREATED, WithSubscription("initial"), WithRetries()); err != nil {
				t.Fatal(err)
			}
			pub, err := NewPublisher(r, WithNamespace(ns), WithEvents(v1.Event_EVENT_ITEM_CREATED))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				stop, done := context.WithTimeout(context.Background(), 5*time.Second)
				defer done()
				if err := sub.Stop(stop); err != nil {
					t.Error(err)
				}
				if err := pub.Stop(stop); err != nil {
					t.Error(err)
				}
				conn, err := amqp.Dial(broker)
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.Close()
				ch, err := conn.Channel()
				if err != nil {
					t.Error(err)
					return
				}
				defer ch.Close()
				q := protocol.Queue(ns, "kit.testing.v1.ItemCreatedEvent", "initial")
				_, _ = ch.QueueDelete(q, false, false, false)
				_, _ = ch.QueueDelete(topology.DeadQueue(q), false, false, false)
				_ = ch.ExchangeDelete(protocol.Exchange(ns, "kit.testing.v1.ItemCreatedEvent"), false, false)
			})
			started := make(chan error, 1)
			go func() { started <- sub.Start(ctx) }()
			tick := time.NewTicker(5 * time.Millisecond)
			defer tick.Stop()
			for {
				var brokerErr *amqp.Error
				if errors.As(sub.LastError(), &brokerErr) && brokerErr.Code == 404 {
					break
				}
				select {
				case err := <-started:
					t.Fatalf("Start returned before the exchange existed: %v", err)
				case <-ctx.Done():
					t.Fatal("missing exchange did not reach QueueBind")
				case <-tick.C:
				}
			}
			if sub.State() != Starting {
				t.Fatalf("missing exchange ended startup: %s", sub.State())
			}
			select {
			case err := <-started:
				t.Fatalf("Start must retry missing exchange: %v", err)
			default:
			}
			switch action {
			case "publisher arrives":
				if err := pub.Start(ctx); err != nil {
					t.Fatal(err)
				}
				select {
				case err := <-started:
					if err != nil {
						t.Fatalf("retry failed: %v", err)
					}
				case <-ctx.Done():
					t.Fatal("subscriber did not recover after exchange declaration")
				}
				if sub.State() != Ready || sub.LastError() != nil {
					t.Fatalf("recovered state: %s %v", sub.State(), sub.LastError())
				}
				cancel() // Successful startup must detach the caller's context.
				delivery, done := context.WithTimeout(t.Context(), 3*time.Second)
				defer done()
				if _, err := pub.Publish(delivery, v1.Event_EVENT_ITEM_CREATED, &v1.ItemCreatedEvent{}, WithErrorOnUnroutable()); err != nil {
					t.Fatal(err)
				}
				select {
				case <-received:
				case <-delivery.Done():
					t.Fatal("recovered subscriber did not consume")
				}
			case "cancel":
				cancel()
				select {
				case err := <-started:
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("cancellation: %v", err)
					}
				case <-time.After(time.Second):
					t.Fatal("startup cancellation did not interrupt retry")
				}
				if sub.State() != Closed {
					t.Fatalf("cancelled state: %s", sub.State())
				}
			case "stop":
				stop, done := context.WithTimeout(t.Context(), time.Second)
				defer done()
				if err := sub.Stop(stop); err != nil {
					t.Fatal(err)
				}
				select {
				case err := <-started:
					if !errors.Is(err, ErrClosed) {
						t.Fatalf("stopped startup: %v", err)
					}
				case <-stop.Done():
					t.Fatal("Stop did not interrupt retry")
				}
			}
		})
	}
}
