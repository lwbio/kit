// Publish a typed protobuf event and wait for its RabbitMQ delivery.
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/google/uuid"
	pb "github.com/lwbio/kit/internal/testpb"
	"github.com/lwbio/kit/pubsub"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	broker, err := pubsub.New("amqp://demo:demo@127.0.0.1:18672/")
	if err != nil {
		return err
	}
	event := pb.Event_EVENT_ITEM_CREATED
	namespace := pubsub.WithNamespace("demo")
	publisher, err := pubsub.NewPublisher(broker, namespace, pubsub.WithEvents(event))
	if err != nil {
		return err
	}
	subscriber, err := pubsub.NewSubscriber(broker, namespace)
	if err != nil {
		return err
	}
	id := uuid.NewString()
	received := make(chan string, 1)
	handle := func(ctx context.Context, msg *pb.ItemCreatedEvent) error {
		// Ignore any backlog from an interrupted run and tolerate redelivery.
		if msg.Id == id {
			select {
			case received <- msg.Id:
			default:
			}
		}
		return nil
	}
	if err := subscriber.Subscribe(handle, event, pubsub.WithSubscription("audit")); err != nil {
		return err
	}
	// Declare the exchange, then bind the queue before publishing.
	if err := publisher.Start(ctx); err != nil {
		return err
	}
	defer publisher.Stop(context.Background())
	if err := subscriber.Start(ctx); err != nil {
		return err
	}
	defer subscriber.Stop(context.Background())
	messageID, err := publisher.Publish(ctx, event, &pb.ItemCreatedEvent{Id: id}, pubsub.WithErrorOnUnroutable())
	if err != nil {
		return err
	}
	fmt.Println("published message:", messageID)
	select {
	case itemID := <-received:
		fmt.Println("audit received item:", itemID)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
