package pubsub

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/lwbio/kit/outbox"
	"github.com/lwbio/kit/pubsub/internal/protocol"
	"github.com/lwbio/kit/transaction"
	amqp "github.com/rabbitmq/amqp091-go"
	"google.golang.org/protobuf/proto"
)

var ErrTransactionsDisabled = errors.New("pubsub: transactional publishing is disabled")
var ErrTransactionRequired = outbox.ErrTransactionRequired

type transactionConfig struct {
	manager transaction.Database
	options []outbox.Option
}

func WithDestinationName(name string) PublisherOption {
	return publisherOption(func(c *publisherConfig) error {
		if name == "" {
			return fmt.Errorf("pubsub: empty destination")
		}
		c.destination = name
		return nil
	})
}
func WithOutbox(manager transaction.Database, opts ...outbox.Option) PublisherOption {
	options := append([]outbox.Option(nil), opts...)
	return publisherOption(func(c *publisherConfig) error {
		if manager == nil || c.transactional != nil {
			return fmt.Errorf("pubsub: expected one outbox manager")
		}
		c.transactional = &transactionConfig{manager, options}
		return nil
	})
}

type amqpDelivery struct{ publisher *Publisher }

func (d amqpDelivery) Ready() bool { return d.publisher.State() == Ready }
func (d amqpDelivery) Deliver(ctx context.Context, m outbox.Message) error {
	err := d.publisher.deliverAMQP(ctx, m)
	if errors.Is(err, ErrUnknown) && d.publisher.State() == Draining {
		return &outbox.DeliveryError{Kind: outbox.DeliveryErrorInfrastructure, Code: "AMQP_UNKNOWN", Err: err}
	}
	if errors.Is(err, ErrUnavailable) || errors.Is(err, amqp.ErrClosed) {
		return &outbox.DeliveryError{Kind: outbox.DeliveryErrorInfrastructure, Code: "AMQP_OFFLINE", Err: err}
	}
	return err
}

// Append writes an event using the caller's active database transaction.
// Start is required only for delivery. Outbox application headers are strings.
func (p *Publisher) Append(ctx context.Context, event PbEvent, value proto.Message, opts ...PublishOption) (string, error) {
	if p.box == nil {
		return "", ErrTransactionsDisabled
	}
	return p.dispatch(ctx, event, value, opts, nil)
}

func (p *Publisher) appendMessage(ctx context.Context, m Message, o publishOptions) error {
	if len(protocol.Exchange(p.cfg.Namespace, m.Operation)) > 255 {
		return fmt.Errorf("pubsub: exchange name exceeds 255 bytes")
	}
	h := map[string]string{"pubsub-routing-key": o.routingKey}
	h["pubsub-error-on-unroutable"] = strconv.FormatBool(o.errorOnUnroutable)
	for k, v := range m.Headers {
		str, ok := v.(string)
		if !ok {
			return fmt.Errorf("pubsub: outbox header %q must be a string", k)
		}
		h[k] = str
	}
	return p.box.Append(ctx, outbox.Message{
		ID:    m.ID,
		Topic: m.Operation, ContentType: m.ContentType, Headers: h, Body: m.Body,
	})
}

func (p *Publisher) deliverAMQP(ctx context.Context, record outbox.Message) error {
	headers := make(amqp.Table, len(record.Headers))
	for k, v := range record.Headers {
		if k != "pubsub-routing-key" && k != "pubsub-error-on-unroutable" {
			headers[k] = v
		}
	}
	m := Message{
		ID: record.ID, Kind: Event, Operation: record.Topic, ContentType: record.ContentType,
		Body: record.Body, Headers: headers,
	}
	g, lifetime, complete, err := p.life.beginDelivery()
	if err != nil {
		return err
	}
	defer complete()
	ctx, cancel := callContext(ctx, lifetime)
	defer cancel()
	return p.publishMessage(ctx, g, m, publishOptions{
		routingKey:        record.Headers["pubsub-routing-key"],
		errorOnUnroutable: record.Headers["pubsub-error-on-unroutable"] == "true",
	})
}

// Requeue schedules a dead message on this publisher's destination.
func (p *Publisher) Requeue(ctx context.Context, id string) error {
	if p.box == nil {
		return ErrTransactionsDisabled
	}
	return p.box.Requeue(ctx, id)
}

// PublicationTasks exposes route-scoped metadata and dead-letter recovery only.
type PublicationTasks interface {
	outbox.Inspector
	Requeue(context.Context, string) error
}

func (p *Publisher) Tasks() PublicationTasks {
	if p == nil || p.box == nil {
		return nil
	}
	return p.box
}
